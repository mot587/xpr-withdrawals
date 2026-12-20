#!/usr/bin/env python3
"""Build the public XPR to Ethereum withdrawals page as static files.

The browser version (utils/xpr_eth_withdrawals.html) makes every visitor page through Hyperion and
Blockscout themselves (about 30 s, and 429s once a few people open it). This does that work once, on
a schedule, and writes:

  <out>/index.html   page with the snapshot embedded (first paint needs no second request)
  <out>/data.json    the same snapshot, polled by the page every 60 s

Run it from cron every few minutes; serve <out> from any static host. A failed run exits non-zero and
leaves the previous files untouched, so the page keeps showing the last good snapshot and flags it as
stale once it is older than 15 minutes.

  python3 build_snapshot.py --out /var/www/xpr-withdrawals
"""
import argparse
import json
import os
import sys
import tempfile
import time
import threading
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

BRIDGE = "0x8329D783F96e48d50f0f1f5a3c7F83b73A5c0218"
# Tried in order; a host whose history index is down (eosusa 2026-10-30: nodeos healthy, every
# get_actions a 504 after 5 s) is skipped after two tries and moved to the back.
HYPERIONS = ["https://proton.eosusa.io", "https://proton.protonuk.io", "https://proton.eu.eosamsterdam.net"]
# Ethereum data comes from Routescan's Etherscan-style API, which needs no key: 2 calls/s and 10,000 calls a day
# per IP. (eth.blockscout.com started answering scripted requests from GitHub runners with a 403 bot wall in
# Dec 2026, and its keyed API needs a sign-up.) An optional ROUTESCAN_API_KEY (free, from routescan.io) raises
# the caps to 5 calls/s and 100,000 a day.
ROUTESCAN = "https://api.routescan.io/v2/network/mainnet/evm/1/etherscan/api"
ROUTESCAN_API_KEY = os.environ.get("ROUTESCAN_API_KEY", "").strip()
ROUTESCAN_GAP = 0.25 if ROUTESCAN_API_KEY else 0.6  # seconds between calls, shared by every thread
RPC_PAGE = 2000
WRAP = "proton.wrap"
SHOW_DAYS = 30
MATCH_BUFFER_DAYS = 3
# With --cache, rows this far before the newest one read last time are read again, for any Blockscout indexed late.
CACHE_OVERLAP = timedelta(hours=6)
CACHE_VERSION = 3  # 3: payouts keyed from Routescan rows (Blockscout had log indexes)

# memo coin -> real payout token on Ethereum. Matching is by contract address, never by symbol:
# the bridge wallet receives look-alike scam tokens named "USDC", "ETH" and so on.
# tol: how far a payout may be from quantity - fee and still pay the request (USDC: within 0.05).
TOKENS = {
    "USDC":  {"addr": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "tol": 0.05, "dec": 6},
    "USDT":  {"addr": "0xdac17f958d2ee523a2206206994597c13d831ec7", "tol": 1e-6, "dec": 6},
    "PYUSD": {"addr": "0x6c3ea9036406852006290770bedfcaba0e23a0e8", "tol": 1e-6, "dec": 6},
    "PAXG":  {"addr": "0x45804880de22913dafe09f4980848ece6ecbaf78", "tol": 1e-6, "dec": 18},
    "PAX":   {"addr": "0x8e870d67f660d95d5be530380d0ec0bd388289e1", "tol": 1e-6, "dec": 18},
    "METAL": {"addr": "0x294559fa758c88d639fd085751e463fee7806eab", "tol": 1e-6, "dec": 18},
    "ETH":   {"addr": "eth", "tol": 2e-8},
}
ADDR_TO_COIN = {t["addr"]: c for c, t in TOKENS.items()}

# Requests that are not owed, by XPR transaction id -> the label the page shows. They are listed as
# excluded, never as waiting: they count toward no waiting total, oldest-waiting age or wallet shortfall,
# and they take no payout in matching (anything the bridge sent such an address shows as unmatched instead).
EXCLUDED = {
    # 1,143,288.20 XUSDC from rohtie1 to 0x8fc774...06716f on 2026-10-17: a hacker's withdrawal
    "66a6b47658faf90e8380014dc1629a233c11ba1107ace717a82172706cfdadb3": "hacker",
}


_routescan_lock = threading.Lock()
_routescan_last = [0.0]


def _routescan_wait():
    """Space Routescan calls ROUTESCAN_GAP apart across all threads, to stay under its per-second cap."""
    with _routescan_lock:
        delay = _routescan_last[0] + ROUTESCAN_GAP - time.time()
        if delay > 0:
            time.sleep(delay)
        _routescan_last[0] = time.time()


def get_json(url, tries=8):
    routescan = url.startswith(ROUTESCAN)
    for i in range(tries):
        try:
            headers = {"User-Agent": "xpr-withdrawals-snapshot/1", "Accept": "application/json"}
            if routescan:
                _routescan_wait()
                if ROUTESCAN_API_KEY:
                    headers["apikey"] = ROUTESCAN_API_KEY  # a header, so the key never lands in a log line
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=30) as r:
                d = json.load(r)
            # Etherscan-style APIs report rate limiting as HTTP 200 {"status":"0","result":"Max rate limit reached"}.
            if routescan and isinstance(d, dict) and d.get("status") == "0" and "rate limit" in str(d.get("result", "")).lower():
                raise RuntimeError(f"rate limited: {d.get('result')!r}")
            return d
        except Exception as e:
            # Refused outright (bot wall, bad key): retrying for 90 s cannot fix that.
            refused = isinstance(e, urllib.error.HTTPError) and e.code in (401, 403)
            if refused or i == tries - 1:
                raise RuntimeError(f"{url}: {e!r}") from e
            # 5xx and 429s come in bursts of a minute or so: back off 1, 2, 4 ... 30 s (~90 s over 8 tries).
            time.sleep(min(2 ** i, 30))


def hyperion_json(path):
    """GET path from the first Hyperion host that answers; a host that fails moves to the back."""
    errors = []
    for host in list(HYPERIONS):
        try:
            return get_json(host + path, tries=2)
        except Exception as e:
            errors.append(f"{host}: {e!r}")
            HYPERIONS.remove(host)
            HYPERIONS.append(host)
    raise RuntimeError("every Hyperion host failed: " + "; ".join(errors))


def iso_no_z(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def unix_iso(s):
    return iso_no_z(datetime.fromtimestamp(int(s), timezone.utc))


def is_addr(s):
    return len(s) == 42 and s.startswith("0x") and all(c in "0123456789abcdefABCDEF" for c in s[2:])


def fetch_requests(since):
    """Every xtokens transfer to proton.wrap in the window, newest first, paged by `before`."""
    seen, before = {}, None
    while True:
        u = (f"/v2/history/get_actions?account={WRAP}&filter=xtokens:transfer&transfer.to={WRAP}"
             f"&limit=1000&sort=desc&after={since}")
        if before:
            u += f"&before={before}"
        d = hyperion_json(u)
        for a in d["actions"]:
            seen[a["global_sequence"]] = a
        if len(d["actions"]) < 1000:
            break
        last = d["actions"][-1]["timestamp"]
        if last == before:
            raise RuntimeError("more than 1000 XPR transfers share one timestamp, cannot page")
        before = last
    out = []
    for a in seen.values():
        x = a["act"]["data"]
        m = str(x.get("memo") or "").split(":")
        # COIN:erc20:0xRecipient:fee, or ETH:mainnet:0xRecipient:fee for native ETH
        # Ethereum only: any ERC-20 memo, and "mainnet" only for native ETH (other coins' mainnet is their own chain).
        if len(m) < 3 or not (m[1] == "erc20" or (m[0] == "ETH" and m[1] == "mainnet")) or not is_addr(m[2]):
            continue
        out.append({
            "ts": a["timestamp"][:19], "trx": a["trx_id"], "from": x["from"], "coin": m[0],
            "to": m[2].lower(), "qty": float(str(x["quantity"]).split()[0]),
            "fee": float(m[3]) if len(m) > 3 and m[3] else 0.0,
        })
    out.sort(key=lambda r: r["ts"])
    return out


def walk(get_page, row_ts, stop, cursor=None, deadline=None):
    """Page newest first from `cursor` (None: the newest page) until a page reaches back past `stop`.
    Returns (rows, cursor): cursor is None once done, else where to resume (out of pages before `deadline`)."""
    rows = []
    while True:
        if deadline and time.time() > deadline:
            return rows, cursor
        page, nxt = get_page(cursor)
        rows += page
        if not page or nxt is None or row_ts(page[-1]) < stop:
            return rows, None
        cursor = nxt
        time.sleep(0.35)


def scan_page(action, cursor):
    """One page of the bridge wallet's `action` list (txlist, tokentx) from Routescan, RPC_PAGE rows newest first,
    paged down by block. The page's oldest block is read again whole on the next page; payouts are keyed, so
    that makes no duplicates."""
    d = get_json(f"{ROUTESCAN}?module=account&action={action}&address={BRIDGE}&sort=desc&page=1&offset={RPC_PAGE}"
                 + (f"&endblock={cursor}" if cursor is not None else ""))
    rows = d.get("result")
    if d.get("status") != "1" or not isinstance(rows, list):
        if str(d.get("message", "")).startswith("No transactions") or str(d.get("message", "")).startswith("No token"):
            return [], None
        raise RuntimeError(f"{action}: {d.get('message')!r} {str(rows)[:200]}")
    if len(rows) < RPC_PAGE:
        return rows, None
    low = int(rows[-1]["blockNumber"])
    if low == int(rows[0]["blockNumber"]):
        raise RuntimeError(f"more than {RPC_PAGE} bridge {action} rows in block {low}, cannot page")
    return rows, low


def erc20_page(cursor):
    """ERC-20 transfers in and out of the bridge wallet (incoming ones, scam tokens included, are dropped later)."""
    return scan_page("tokentx", cursor)


def eth_page(cursor):
    """Transactions of the bridge wallet; the ERC-20 payout calls among them carry no ETH and are dropped later."""
    return scan_page("txlist", cursor)


def erc20_payout(t):
    if t["from"].lower() != BRIDGE.lower():
        return None
    tok, to = t["contractAddress"].lower(), t["to"].lower()
    return {
        # tokentx has no log index; each payout is its own transaction with one transfer, and token,
        # recipient and value are in the key too, so two transfers in one transaction still stay apart.
        "key": f'{t["hash"]}:{tok}:{to}:{t["value"]}',
        "ts": unix_iso(t["timeStamp"]), "hash": t["hash"], "tok": tok,
        "to": to, "amt": int(t["value"]) / 10 ** int(t["tokenDecimal"]),
        "name": "",  # Routescan gives no contract names (Blockscout's were e.g. "CircleDeposit1")
    }


def eth_payout(t):
    if t["from"].lower() != BRIDGE.lower() or int(t["value"]) <= 0 or t.get("isError") != "0" \
            or t.get("txreceipt_status") not in ("1", ""):
        return None
    return {
        "key": t["hash"], "ts": unix_iso(t["timeStamp"]), "hash": t["hash"], "tok": "eth",
        "to": t["to"].lower(), "amt": int(t["value"]) / 1e18, "name": "",
    }


PAYOUT_SOURCES = {  # name -> (page getter, row timestamp, row -> payout or None)
    "erc20": (erc20_page, lambda t: unix_iso(t["timeStamp"]), erc20_payout),
    "eth": (eth_page, lambda t: unix_iso(t["timeStamp"]), eth_payout),
}


def fetch_payouts(name, since, state, progress, deadline):
    """Outgoing payouts of one kind back to `since`, newest first.

    `state` is this kind's entry from the previous run's cache: {"items": payouts, "head": newest row read,
    "resume": cursor}. Its items are reused, so Blockscout is only read back to CACHE_OVERLAP before its head; a
    "resume" cursor means an earlier run ran out of time before reaching `since`, so the walk carries on
    from there. The new state goes into progress[name] even when the window is not yet covered, so a
    cache that takes several runs to fill still fills. Returns the payouts, or None while incomplete."""
    get_page, row_ts, to_payout = PAYOUT_SOURCES[name]
    pay = {p["key"]: p for p in (state or {}).get("items", ()) if p["ts"] >= since}
    head = (state or {}).get("head")  # set even when the window holds no payouts of this kind
    resume = (state or {}).get("resume") if head else None

    def take(rows):
        nonlocal head
        for t in rows:
            head = max(head or "", row_ts(t))
            p = to_payout(t)
            if p and p["ts"] >= since:
                pay[p["key"]] = p  # a payout read again in the overlap replaces its cached copy

    if head:
        newest = datetime.strptime(head, "%Y-%m-%dT%H:%M:%S")
        take(walk(get_page, row_ts, max(since, iso_no_z(newest - CACHE_OVERLAP)))[0])  # short: never cut off
        if resume is not None:
            rows, resume = walk(get_page, row_ts, since, resume, deadline)
            take(rows)
    else:
        rows, resume = walk(get_page, row_ts, since, None, deadline)
        take(rows)
    progress[name] = {"items": list(pay.values()), "head": head, "resume": resume}
    return None if resume is not None else list(pay.values())


def fetch_wallet():
    def raw(params):
        d = get_json(f"{ROUTESCAN}?module=account&address={BRIDGE}&tag=latest&{params}")
        if d.get("status") != "1":
            raise RuntimeError(f"wallet {params}: {d.get('message')!r} {str(d.get('result'))[:200]}")
        return int(d["result"])
    w = {"ETH": raw("action=balance") / 1e18}
    for coin, t in TOKENS.items():
        if t["addr"] != "eth":
            w[coin] = raw(f"action=tokenbalance&contractaddress={t['addr']}") / 10 ** t["dec"]
    return w


def match(reqs, pay):
    """Requests and payouts are both walked oldest first. Repeat withdrawals of the same amount to one
    address are interchangeable, so each request takes the EARLIEST unused payout after it."""
    reqs.sort(key=lambda r: r["ts"])
    pay.sort(key=lambda p: p["ts"])
    # 30 days is ~3k requests x ~5k payouts, so look payouts up by (token, recipient), oldest first.
    by_key = {}
    for p in pay:
        p["used"] = False
        by_key.setdefault((p["tok"], p["to"]), []).append(p)
    for r in reqs:
        r["net"] = r["qty"] - r["fee"]
        if r["trx"] in EXCLUDED:
            r["state"] = "excluded"
            continue
        t = TOKENS.get(r["coin"])
        if not t:
            r["state"] = "unmapped"
            continue
        hit = next((p for p in by_key.get((t["addr"], r["to"]), ())
                    if not p["used"] and p["ts"] >= r["ts"] and abs(p["amt"] - r["net"]) <= t["tol"]), None)
        if hit:
            hit["used"] = True
            r["state"], r["payout"] = "paid", hit
        else:
            r["state"] = "waiting"
    for r in reqs:
        if r["state"] == "waiting":
            t = TOKENS[r["coin"]]
            r["others"] = [p for p in by_key.get((t["addr"], r["to"]), ()) if not p["used"] and p["ts"] >= r["ts"]]


def snapshot(cache, progress, deadline=None):
    """The page data. Payout cache state for the next run's --cache goes into `progress` as it is read."""
    now = datetime.now(timezone.utc)
    since = iso_no_z(now - timedelta(days=SHOW_DAYS))
    read_since = iso_no_z(now - timedelta(days=SHOW_DAYS + MATCH_BUFFER_DAYS))
    # Hyperion and Blockscout are independent hosts, and the two payout walks are independent of each
    # other, so read all of them side by side.
    with ThreadPoolExecutor(4) as ex:
        f_req, f_wal = ex.submit(fetch_requests, read_since), ex.submit(fetch_wallet)
        f_pay = {n: ex.submit(fetch_payouts, n, read_since, cache.get(n), progress, deadline) for n in PAYOUT_SOURCES}
        parts = {n: f.result() for n, f in f_pay.items()}
        allr, wallet = f_req.result(), f_wal.result()
    short = [n for n, p in parts.items() if p is None]
    if short:
        oldest = {n: min((p["ts"] for p in progress[n]["items"]), default="-") for n in short}
        raise RuntimeError(f"payout cache still filling (time budget used up), read back to {oldest}; "
                           f"the next run carries on from there")
    pay = [p for part in parts.values() for p in part]
    match(allr, pay)
    reqs = [r for r in allr if r["ts"] >= since]

    waiting, unmapped, paid, excluded = [], [], [], []
    for r in reqs:
        base = [r["ts"], r["from"], r["coin"], r["qty"], r["fee"], r["to"], r["trx"]]
        if r["state"] == "waiting":
            waiting.append(base + [[[p["hash"], p["ts"], p["amt"]] for p in r["others"]]])
        elif r["state"] == "excluded":
            excluded.append(base + [EXCLUDED[r["trx"]]])
        elif r["state"] == "paid":
            paid.append(base + [r["payout"]["ts"], r["payout"]["amt"], r["payout"]["hash"]])
        else:
            unmapped.append(base)
    paid.sort(key=lambda x: x[0], reverse=True)
    # USDC the bridge wallet sent that paid no request: treasury moves, payouts of requests older than the
    # read window, or partial payments. Listed so readers can see where funds went while requests wait.
    usdc = TOKENS["USDC"]["addr"]
    unmatched = sorted(([p["ts"], p["to"], p["amt"], p["hash"], p["name"]] for p in pay
                        if p["tok"] == usdc and not p["used"] and p["ts"] >= since), reverse=True)
    return {
        "generated": iso_no_z(now),
        "bridge": BRIDGE,
        "total": len(reqs),
        "payouts_read": len(pay),
        "wallet": wallet,
        # row layouts, consumed by template.html:
        # waiting: [ts, from, coin, qty, fee, to, xpr_trx, [[eth_hash, ts, amt], ...]]
        # paid:    [ts, from, coin, qty, fee, to, xpr_trx, paid_ts, paid_amt, eth_hash], every one, newest first
        # unmapped: [ts, from, coin, qty, fee, to, xpr_trx] (a coin with no Ethereum contract in TOKENS)
        "waiting": waiting,
        "paid": paid,
        "unmapped": unmapped,
        # excluded: [ts, from, coin, qty, fee, to, xpr_trx, label] (EXCLUDED: not owed, e.g. a hacker's request)
        "excluded": excluded,
        "usdc_unmatched": unmatched,  # [[ts, to, amt, eth_hash, blockscout_name], ...], newest first
    }


def write_atomic(path, text):
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, help="directory served by the web host")
    ap.add_argument("--cache", help="JSON file that keeps payouts between runs, so only new ones are read")
    ap.add_argument("--budget", type=float, default=25,
                    help="minutes to spend filling an empty or partial cache before saving progress and failing")
    args = ap.parse_args()
    here = os.path.dirname(os.path.abspath(__file__))
    with open(os.path.join(here, "template.html"), encoding="utf-8") as f:
        template = f.read()
    if "/*SNAPSHOT*/null" not in template:
        raise RuntimeError("template.html has no /*SNAPSHOT*/null placeholder")
    cache = {}
    if args.cache and os.path.exists(args.cache):
        try:
            with open(args.cache, encoding="utf-8") as f:
                cache = json.load(f)
            if cache.get("v") != CACHE_VERSION:
                cache = {}
        except Exception as e:  # a bad cache only costs one full read
            print("ignoring unreadable cache:", repr(e), file=sys.stderr)
    t0 = time.time()
    progress = {}
    try:
        snap = snapshot(cache, progress, t0 + args.budget * 60)
    finally:
        # Saved even when the run fails, so the payouts read so far are not read again next time.
        if args.cache and progress:
            saved = {"v": CACHE_VERSION}
            for n in PAYOUT_SOURCES:
                st = progress.get(n) or cache.get(n)  # a walk that failed keeps its previous state
                if st:
                    saved[n] = {"items": [{k: v for k, v in p.items() if k != "used"} for p in st["items"]],
                                "head": st.get("head"), "resume": st.get("resume")}
            path = os.path.abspath(args.cache)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            write_atomic(path, json.dumps(saved, separators=(",", ":")))
            print("payout cache:", {n: len(saved[n]["items"]) for n in PAYOUT_SOURCES if n in saved},
                  "partial:", [n for n in PAYOUT_SOURCES if n in saved and saved[n]["resume"] is not None])
    data = json.dumps(snap, separators=(",", ":"))
    os.makedirs(args.out, exist_ok=True)
    # data.json first: a page that loads between the two writes then sees the newer snapshot.
    write_atomic(os.path.join(args.out, "data.json"), data)
    write_atomic(os.path.join(args.out, "index.html"), template.replace("/*SNAPSHOT*/null", data.replace("</", "<\\/")))
    print(f"{snap['generated']}Z waiting={len(snap['waiting'])} paid={len(snap['paid'])} excluded={len(snap['excluded'])} usdc_unmatched={len(snap['usdc_unmatched'])} "
          f"payouts={snap['payouts_read']} cached={sum(len(cache.get(n, {}).get('items', ())) for n in PAYOUT_SOURCES)} "
          f"took={time.time() - t0:.1f}s -> {args.out}")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("snapshot failed:", repr(e), file=sys.stderr)
        sys.exit(1)
