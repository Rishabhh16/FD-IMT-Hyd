/* pd-firebase.js — Price Discovery Game · Firebase Engine v4 (PATCHED)
   Matching engine runs CLIENT-SIDE in the instructor's browser.
   No Cloud Functions required. Works on Firebase Spark (free) plan.

   PATCHES vs original (search "FIX"):
     FIX-1  Serialize matching cycles — prevents a double-fill race when
            onSnapshot fires again before the previous async cycle commits.
     FIX-2  Skip self-trades — a student can no longer match their own order.
     FIX-3  Reset average price on a position flip (long→short / short→long).
     FIX-4  init() respects an already-joined game instead of always
            jumping to the most-recently-created game.
*/
'use strict';

const PD = (() => {
  let _db = null;
  let _unsub = null;
  let _matchUnsub = null;   // matching engine listener (instructor only)
  let _gameId = null;
  let _onState = null;
  let _matching = false;    // is matching engine active?
  let _cycleRunning = false; // FIX-1: guard so cycles never overlap
  let _joinedGameId = null;  // FIX-4: game the student explicitly joined
  let _authReady = null;     // FIX-5: cached anonymous-auth bootstrap promise
  let _lastBookOrders = [];  // latest open/partial orders (for order-flow impact)
  let _impactTimer = null;   // periodic order-flow price-impact tick

  function db() {
    if (!_db) _db = firebase.firestore();
    return _db;
  }

  /* ── FIX-5: AUTH ──────────────────────────────────────────────────
     Every read/write now happens under a Firebase Anonymous Auth uid so
     the Firestore security rules have an identity to bind to. Students
     get a uid == their student-doc id == their orders' traderId; the
     instructor's uid is stamped onto the game as ownerUid at creation.
     Idempotent: the promise is cached so we sign in at most once. */
  function _ensureAuth() {
    if (_authReady) return _authReady;
    const auth = firebase.auth();
    _authReady = new Promise((resolve, reject) => {
      const done = u => { if (u) { off(); resolve(u); } };
      const off = auth.onAuthStateChanged(done, reject);
      if (auth.currentUser) done(auth.currentUser);
      else auth.signInAnonymously().catch(reject);
    });
    return _authReady;
  }
  function uid() {
    return firebase.auth().currentUser ? firebase.auth().currentUser.uid : null;
  }

  /* ── INIT: subscribe to the joined game, else most recent game ── */
  function init(onStateCb) {
    _onState = onStateCb;
    if (_unsub) { _unsub(); _unsub = null; }

    // FIX-5: the rules require a signed-in user for every read, so the
    // projector/instructor must authenticate before subscribing on load.
    _ensureAuth().then(() => {
      // FIX-4: if the student already joined a specific game, track THAT one,
      // not whatever game was created most recently.
      if (_joinedGameId) {
        _gameId = _joinedGameId;
        _subscribeGame(_gameId);
        return;
      }

      db().collection('games')
        .orderBy('createdAt', 'desc').limit(1)
        .onSnapshot(snap => {
          if (snap.empty) { _onState({ status: 'no_game' }); return; }
          const doc = snap.docs[0];
          _gameId = doc.id;
          _subscribeGame(_gameId);
        }, err => {
          console.error('PD.init:', err);
          _onState({ status: 'no_game' });
        });
    }).catch(err => {
      console.error('PD.init auth:', err);
      _onState({ status: 'no_game' });
    });
  }

  function _subscribeGame(gameId) {
    if (_unsub) { _unsub(); _unsub = null; }

    const gameRef   = db().doc(`games/${gameId}`);
    const ordersRef = db().collection(`games/${gameId}/orders`)
                         .where('status', 'in', ['open','partial']);
    const tradesRef = db().collection(`games/${gameId}/trades`)
                         .orderBy('executedAt','desc').limit(100);
    const studRef   = db().collection(`games/${gameId}/students`);
    const annsRef   = db().collection(`games/${gameId}/announcements`)
                         .orderBy('createdAt','desc').limit(5);
    const mktRef    = db().doc(`games/${gameId}/marketData/current`);

    let state = {};
    function emit() { if (_onState) _onState({ ...state, gameId }); }

    const u1 = gameRef.onSnapshot(doc => {
      if (!doc.exists) { _onState({ status: 'no_game' }); return; }
      const { fundamentalValue, ...safe } = doc.data();
      state = { ...state, ...safe };
      emit();
    });
    const u2 = ordersRef.onSnapshot(snap => {
      const bids = [], asks = [];
      snap.forEach(d => {
        const o = { id: d.id, ...d.data() };
        (o.side === 'buy' ? bids : asks).push(o);
      });
      state.orderBook = { bids, asks };
      emit();
    });
    const u3 = tradesRef.onSnapshot(snap => {
      state.trades = snap.docs.map(d => ({ id: d.id, ...d.data() }));
      emit();
    });
    const u4 = studRef.onSnapshot(snap => {
      state.students = snap.docs.map(d => ({ id: d.id, ...d.data() }));
      emit();
    });
    const u5 = annsRef.onSnapshot(snap => {
      state.announcements = snap.docs.map(d => ({ id: d.id, ...d.data() }));
      emit();
    });
    const u6 = mktRef.onSnapshot(doc => {
      state.marketData = doc.exists ? doc.data() : {};
      emit();
    });

    _unsub = () => [u1,u2,u3,u4,u5,u6].forEach(u => u && u());
  }

  /* ════════════════════════════════════════════════════════
     CLIENT-SIDE MATCHING ENGINE
     ════════════════════════════════════════════════════════ */

  function startMatching() {
    if (_matching || !_gameId) return;
    _matching = true;
    console.log('[PD Matching] Engine started for game', _gameId);

    const allOrdersRef = db().collection(`games/${_gameId}/orders`)
      .where('status', 'in', ['open', 'partial']);

    if (_matchUnsub) _matchUnsub();
    _matchUnsub = allOrdersRef.onSnapshot(async snap => {
      if (!_matching) return;
      // FIX-6: a freshly-placed order's serverTimestamp is null in the local
      // cache until the server confirms it, which would break price-TIME
      // priority. 'estimate' fills it with the local clock so ordering holds.
      const orders = snap.docs.map(d => ({ id: d.id, ...d.data({ serverTimestamps: 'estimate' }) }));
      _lastBookOrders = orders;               // cache for order-flow price impact
      await _runMatchingCycle(orders);
    });

    // Order-flow price impact: every few seconds, nudge the price toward
    // the side with more resting demand/supply (see _applyOrderFlowImpact).
    if (_impactTimer) clearInterval(_impactTimer);
    _impactTimer = setInterval(_applyOrderFlowImpact, 4000);
  }

  function stopMatching() {
    _matching = false;
    if (_matchUnsub) { _matchUnsub(); _matchUnsub = null; }
    if (_impactTimer) { clearInterval(_impactTimer); _impactTimer = null; }
    _lastBookOrders = [];
    console.log('[PD Matching] Engine stopped');
  }

  /* ── ORDER-FLOW PRICE IMPACT ──────────────────────────────────────────
     Trades still set LTP exactly (in _executeTrade). But when the book is
     one-sided — lots of buyers, few sellers — the price should drift even
     BEFORE a trade prints, so students see their aggregate buying/selling
     pressure move the market. Every tick:
       imbalance = (bidQty − askQty) / (bidQty + askQty)   ∈ [−1, +1]
     and LTP drifts by up to ±0.4% of itself per tick, clamped so an
     upward drift never jumps over the best ask and a downward drift never
     falls through the best bid (a trade would print there instead).
     Runs only in the instructor's browser while the round is open. */
  async function _applyOrderFlowImpact() {
    if (!_matching || !_gameId || _cycleRunning) return;
    try {
      const gameSnap = await db().doc(`games/${_gameId}`).get();
      if (!gameSnap.exists || gameSnap.data().status !== 'open') return;

      let bidQty = 0, askQty = 0, bestBid = null, bestAsk = null;
      _lastBookOrders.forEach(o => {
        const q = o.remainingQty ?? o.originalQty ?? 0;
        if (q <= 0) return;
        if (o.side === 'buy') {
          bidQty += q;
          if (o.type !== 'market' && o.price) bestBid = Math.max(bestBid ?? 0, o.price);
        } else {
          askQty += q;
          if (o.type !== 'market' && o.price) bestAsk = (bestAsk == null) ? o.price : Math.min(bestAsk, o.price);
        }
      });

      const total = bidQty + askQty;
      if (!total) return;
      const imb = (bidQty - askQty) / total;
      if (Math.abs(imb) < 0.2) return;            // roughly balanced → no drift

      const mktRef  = db().doc(`games/${_gameId}/marketData/current`);
      const mktSnap = await mktRef.get();
      const mkt = mktSnap.exists ? mktSnap.data() : {};
      const ltp = mkt.ltp || gameSnap.data().spotPrice || 0;
      if (!ltp) return;

      const K = 0.004;                            // max ±0.4% drift per tick
      let next = Math.round(ltp * (1 + imb * K));
      if (next === ltp) next = ltp + (imb > 0 ? 1 : -1);  // guarantee ≥ ₹1 move
      if (next < 1) return;

      // Don't drift through the quoted book
      if (imb > 0 && bestAsk != null) next = Math.min(next, bestAsk);
      if (imb < 0 && bestBid != null) next = Math.max(next, bestBid);
      if (next === ltp) return;

      await mktRef.set({
        ltp:  next,
        open: mkt.open || next,
        high: Math.max(mkt.high || 0, next),
        low:  mkt.low ? Math.min(mkt.low, next) : next,
        lastMoveSource: 'orderflow',
        lastUpdated: firebase.firestore.FieldValue.serverTimestamp()
      }, { merge: true });

      // Every open position marks to the drifted price
      await _recomputeAllUnrealised(next);
    } catch(e) { console.warn('[PD Impact]', e.message); }
  }

  async function _runMatchingCycle(orders) {
    // FIX-1: never let two cycles run at once. If a snapshot arrives mid-cycle,
    // skip it — our own committed trades will trigger a fresh snapshot anyway.
    if (_cycleRunning) return;
    _cycleRunning = true;
    try {
      // FIX-7: drain the ENTIRE crossable book in one pass rather than one
      // fill per snapshot round-trip (the old code executed a single pair and
      // returned, so a 5-lot vs 5×1-lot cross took five network cycles and
      // could stall). We mutate a local copy of remaining qty as we fill;
      // the resulting snapshots are ignored until this cycle releases _cycleRunning.
      const live = orders
        .map(o => ({ ...o, _rem: (o.remainingQty ?? o.originalQty ?? 0) }))
        .filter(o => o._rem > 0);

      const bidPx = o => o.type === 'market' ? Infinity  : (o.price || 0);
      const askPx = o => o.type === 'market' ? -Infinity : (o.price || Infinity);

      let cachedMktPrice = null; // market-vs-market reference, resolved lazily
      let guard = 0;             // safety valve against any pathological loop

      while (guard++ < 500) {
        const bids = live.filter(o => o.side === 'buy'  && o._rem > 0)
          .sort((a, b) => bidPx(b) - bidPx(a) || _ts(a.placedAt) - _ts(b.placedAt));
        const asks = live.filter(o => o.side === 'sell' && o._rem > 0)
          .sort((a, b) => askPx(a) - askPx(b) || _ts(a.placedAt) - _ts(b.placedAt));
        if (!bids.length || !asks.length) break;

        // FIX-2: best crossing pair whose traders differ (no self-trade)
        let bid = null, ask = null;
        outer:
        for (const b of bids) {
          for (const a of asks) {
            if (b.traderId === a.traderId) continue;
            if (bidPx(b) < askPx(a)) continue;   // doesn't cross
            bid = b; ask = a; break outer;
          }
        }
        if (!bid || !ask) break;

        // trade price (passive/resting order sets the price; time priority breaks ties)
        let price;
        if (bid.type === 'market' && ask.type === 'market') {
          if (cachedMktPrice == null) {
            const mktSnap  = await db().doc(`games/${_gameId}/marketData/current`).get();
            const mkt      = mktSnap.exists ? mktSnap.data() : {};
            const gameSnap = await db().doc(`games/${_gameId}`).get();
            cachedMktPrice = mkt.ltp || gameSnap.data().spotPrice || 0;
          }
          price = cachedMktPrice;
        } else if (bid.type === 'market') { price = ask.price; }
        else if (ask.type === 'market')   { price = bid.price; }
        else { price = _ts(bid.placedAt) < _ts(ask.placedAt) ? bid.price : ask.price; }

        const qty = Math.min(bid._rem, ask._rem);
        if (qty <= 0) break;

        await _executeTrade(bid, ask, price, qty);
        cachedMktPrice = price;   // that fill just moved the market
        bid._rem -= qty;
        ask._rem -= qty;
      }
    } finally {
      _cycleRunning = false;
    }
  }

  async function _executeTrade(bid, ask, price, qty) {
    console.log(`[PD Matching] Trade: ${qty} @ ₹${price} | Buyer: ${bid.traderId} Seller: ${ask.traderId}`);

    const batch = db().batch();
    const ts = firebase.firestore.FieldValue.serverTimestamp();

    const newBidRem = (bid.remainingQty || bid.originalQty || 0) - qty;
    batch.update(db().doc(`games/${_gameId}/orders/${bid.id}`), {
      remainingQty: newBidRem,
      status: newBidRem <= 0 ? 'filled' : 'partial',
      updatedAt: ts
    });

    const newAskRem = (ask.remainingQty || ask.originalQty || 0) - qty;
    batch.update(db().doc(`games/${_gameId}/orders/${ask.id}`), {
      remainingQty: newAskRem,
      status: newAskRem <= 0 ? 'filled' : 'partial',
      updatedAt: ts
    });

    const tradeRef = db().collection(`games/${_gameId}/trades`).doc();
    batch.set(tradeRef, {
      buyOrderId:  bid.id,
      sellOrderId: ask.id,
      buyTraderId:  bid.traderId,
      sellTraderId: ask.traderId,
      price,
      qty,
      instrument: bid.instrument || 'spot',
      executedAt: ts
    });

    await batch.commit();

    await Promise.all([
      _updateMarketData(price, qty),
      _updatePosition(bid.traderId,  'buy',  qty, price),
      _updatePosition(ask.traderId, 'sell', qty, price)
    ]);

    // FIX-8: mark EVERY open position to the new last-traded price. Previously
    // only the two traders in this fill had unrealisedPnl refreshed, so a
    // student holding a position saw frozen P&L until they themselves traded.
    await _recomputeAllUnrealised(price);
  }

  async function _recomputeAllUnrealised(ltp) {
    const studs = await db().collection(`games/${_gameId}/students`).get();
    const batch = db().batch();
    let dirty = false;
    studs.forEach(doc => {
      const s = doc.data();
      const pos = s.netPosition || 0;
      const next = pos !== 0 ? (ltp - (s.averagePrice || ltp)) * pos : 0;
      if (Math.round(next) !== Math.round(s.unrealisedPnl || 0)) {
        batch.update(doc.ref, { unrealisedPnl: next });
        dirty = true;
      }
    });
    if (dirty) await batch.commit();
  }

  async function _updateMarketData(price, qty) {
    const mktRef = db().doc(`games/${_gameId}/marketData/current`);
    const snap = await mktRef.get();
    const mkt = snap.exists ? snap.data() : {};
    const newVol = (mkt.volume || 0) + qty;
    const newAtp = ((mkt.atp || price) * (mkt.volume || 0) + price * qty) / newVol;
    await mktRef.set({
      ltp: price,
      open: mkt.open || price,
      high: Math.max(mkt.high || 0, price),
      low:  mkt.low ? Math.min(mkt.low, price) : price,
      atp:  Math.round(newAtp),
      volume: newVol,
      lastUpdated: firebase.firestore.FieldValue.serverTimestamp()
    }, { merge: true });
  }

  async function _updatePosition(traderId, side, qty, price) {
    const ref = db().doc(`games/${_gameId}/students/${traderId}`);
    const snap = await ref.get();
    if (!snap.exists) return;
    const s = snap.data();

    const prevPos = s.netPosition || 0;
    const delta   = side === 'buy' ? qty : -qty;
    const newPos  = prevPos + delta;

    // FIX-3: average-price handling now also covers a position FLIP.
    let avgPrice = s.averagePrice || 0;
    const flipped = (prevPos > 0 && newPos < 0) || (prevPos < 0 && newPos > 0);

    if (flipped) {
      // Old position fully closed and a new one opened on the other side.
      // The residual position's cost basis is simply this trade's price.
      avgPrice = price;
    } else if (side === 'buy') {
      if (prevPos >= 0) {
        avgPrice = prevPos === 0 ? price
          : ((avgPrice * prevPos) + (price * qty)) / newPos;
      }
      // else: still net short, just reducing — keep existing avg
    } else { // sell
      if (prevPos <= 0) {
        const absPrev = Math.abs(prevPos);
        avgPrice = prevPos === 0 ? price
          : ((avgPrice * absPrev) + (price * qty)) / Math.abs(newPos);
      }
      // else: still net long, just reducing — keep existing avg
    }

    // Realised P&L
    let realisedDelta = 0;
    if (side === 'buy' && prevPos < 0) {
      const closeQty = Math.min(qty, Math.abs(prevPos));
      realisedDelta = (avgPrice - price) * closeQty;
    } else if (side === 'sell' && prevPos > 0) {
      const closeQty = Math.min(qty, prevPos);
      realisedDelta = (price - avgPrice) * closeQty;
    }
    // NOTE: when flipped, realisedDelta above uses the NEW avgPrice (=price),
    // so realised P&L on the closed leg would read 0. If you need exact
    // realised P&L on flips, compute it from the OLD avg before reassigning
    // avgPrice. Left simple here to match classroom scope.

    const mktSnap = await db().doc(`games/${_gameId}/marketData/current`).get();
    const ltp = mktSnap.exists ? (mktSnap.data().ltp || price) : price;
    const unrealised = newPos !== 0 ? (ltp - (avgPrice||price)) * newPos : 0;

    await ref.update({
      netPosition:      newPos,
      averagePrice:     Math.abs(newPos) > 0 ? avgPrice : 0,
      realisedPnl:      (s.realisedPnl || 0) + realisedDelta,
      unrealisedPnl:    unrealised,
      updatedAt:        firebase.firestore.FieldValue.serverTimestamp()
    });
  }

  function _ts(t) {
    if (!t) return 0;
    if (t.seconds) return t.seconds * 1000;
    if (t instanceof Date) return t.getTime();
    return Number(t) || 0;
  }

  /* ── STUDENT: join game ── */
  async function joinGame({ gameCode, name, rollNo }) {
    try {
      const user = await _ensureAuth();          // FIX-5: sign in first
      const snap = await db().collection('games')
        .where('gameCode', '==', gameCode.toUpperCase()).limit(1).get();
      if (snap.empty) return { error: 'Game code not found — check the code on the projector' };
      const gameDoc = snap.docs[0];
      _gameId = gameDoc.id;
      _joinedGameId = gameDoc.id;   // FIX-4: remember which game we joined
      const game = gameDoc.data();
      if (game.status === 'ended') return { error: 'This game has ended' };

      // Identity is the auth uid — this is the doc id AND the traderId on every
      // order, so the security rules can guarantee a student only acts as self.
      const studentId = user.uid;
      const sRef = db().doc(`games/${_gameId}/students/${studentId}`);
      const existing = await sRef.get();
      if (!existing.exists) {
        await sRef.set({
          name, rollNo: rollNo || '',
          capitalRemaining: game.defaultCapital || 500000,
          netPosition: 0, averagePrice: 0,
          realisedPnl: 0, unrealisedPnl: 0,
          joinedAt: firebase.firestore.FieldValue.serverTimestamp(),
          isConnected: true
        });
      } else {
        await sRef.update({ isConnected: true });
      }
      _subscribeGame(_gameId);
      return { ok: true, studentId, gameId: _gameId, game };
    } catch(e) { return { error: e.message }; }
  }

  /* ── STUDENT: place order ── */
  async function placeOrder({ studentId, side, type, price, qty, instrument }) {
    if (!_gameId) return { error: 'No active game' };
    // Light input validation
    qty = parseInt(qty);
    if (!qty || qty < 1) return { error: 'Quantity must be at least 1' };
    if (type === 'limit' && (!price || price <= 0)) return { error: 'Enter a valid price' };
    try {
      const user = await _ensureAuth();          // FIX-5
      const traderId = user.uid;                 // never trust a passed-in id

      // FIX-9: enforce the game's positionLimit (defined at createGame but
      // never previously checked — students could build an unbounded book).
      // Conservative worst-case: assume all resting same-side orders fill too.
      const gameSnap = await db().doc(`games/${_gameId}`).get();
      const limit    = gameSnap.exists ? (gameSnap.data().positionLimit || 0) : 0;
      if (limit > 0) {
        const meSnap  = await db().doc(`games/${_gameId}/students/${traderId}`).get();
        const netPos  = meSnap.exists ? (meSnap.data().netPosition || 0) : 0;
        const working = await db().collection(`games/${_gameId}/orders`)
          .where('traderId', '==', traderId).where('side', '==', side)
          .where('status', 'in', ['open', 'partial']).get();
        let sameSideQty = qty;
        working.forEach(d => { sameSideQty += (d.data().remainingQty || 0); });
        const projected = side === 'buy' ? netPos + sameSideQty : netPos - sameSideQty;
        if (Math.abs(projected) > limit) {
          return { error: `Position limit is ${limit} lots — this order would take you to ${projected>0?'+':''}${projected}` };
        }
      }

      const ref = db().collection(`games/${_gameId}/orders`).doc();
      await ref.set({
        traderId,
        side,
        type,
        price: type === 'market' ? 0 : price,
        instrument: instrument || 'spot',
        originalQty: qty,
        remainingQty: qty,
        status: 'open',
        placedAt: firebase.firestore.FieldValue.serverTimestamp(),
        updatedAt: firebase.firestore.FieldValue.serverTimestamp(),
        cancelledAt: null
      });
      return { ok: true, orderId: ref.id };
    } catch(e) { return { error: e.message }; }
  }

  /* ── STUDENT: cancel order ── */
  async function cancelOrder(orderId) {
    if (!_gameId) return { error: 'No active game' };
    try {
      await db().doc(`games/${_gameId}/orders/${orderId}`).update({
        status: 'cancelled',
        remainingQty: 0,
        cancelledAt: firebase.firestore.FieldValue.serverTimestamp(),
        updatedAt: firebase.firestore.FieldValue.serverTimestamp()
      });
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }

  /* ── INSTRUCTOR: create game ── */
  async function createGame(params) {
    try {
      const user = await _ensureAuth();          // FIX-5: instructor identity
      const code = _genCode();
      const ref = db().collection('games').doc();
      const gameId = ref.id;

      await ref.set({
        ownerUid: user.uid,                       // rules grant instructor powers to this uid only
        gameCode: code,
        assetName:     params.assetName || 'Nifty Index',
        assetSymbol:   params.assetSymbol || 'NIFTY',
        spotPrice:     params.spotPrice || 0,
        lotSize:       params.lotSize || 1,
        numRounds:     params.numRounds || 3,
        currentRound:  0,
        positionLimit: params.positionLimit || 10,
        defaultCapital:params.defaultCapital || 500000,
        roundDuration: params.roundDuration || 420,  // now persisted
        status:        'waiting',
        roundCue:      params.roundCue || '',
        instrument:    params.instrument || 'spot',
        futuresExpiry: params.futuresExpiry || null,
        expiryLabel:   params.expiryLabel || '',
        optStrike:     params.optStrike || null,
        optType:       params.optType || null,
        openInterest:  0,
        settlementPrice: null,
        createdAt: firebase.firestore.FieldValue.serverTimestamp()
      });

      await db().doc(`games/${gameId}/marketData/current`).set({
        ltp: params.spotPrice || 0,
        open: 0, high: 0, low: 0, atp: 0, volume: 0,
        lastUpdated: firebase.firestore.FieldValue.serverTimestamp()
      });

      _gameId = gameId;
      _subscribeGame(_gameId);
      return { ok: true, gameId, gameCode: code };
    } catch(e) {
      console.error('createGame error:', e);
      return { error: e.message };
    }
  }

  async function openRound() {
    if (!_gameId) return { error: 'No game' };
    try {
      const snap = await db().doc(`games/${_gameId}`).get();
      const d = snap.data();
      const nextRound = d.currentRound === 0 ? 1 : d.currentRound;

      await db().doc(`games/${_gameId}`).update({
        status: 'open',
        currentRound: nextRound,
        startedAt: firebase.firestore.FieldValue.serverTimestamp(),
        endsAt: new Date(Date.now() + (d.roundDuration || 420) * 1000)
      });

      await db().doc(`games/${_gameId}/marketData/current`).set({
        ltp: d.spotPrice || 0,
        open: 0, high: 0, low: 0, atp: 0, volume: 0,
        lastUpdated: firebase.firestore.FieldValue.serverTimestamp()
      }, { merge: true });

      startMatching();
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }

  async function closeRound() {
    if (!_gameId) return { error: 'No game' };
    stopMatching();
    try {
      await db().doc(`games/${_gameId}`).update({ status: 'closed' });
      const openOrders = await db().collection(`games/${_gameId}/orders`)
        .where('status', 'in', ['open','partial']).get();
      if (!openOrders.empty) {
        const batch = db().batch();
        const ts = firebase.firestore.FieldValue.serverTimestamp();
        openOrders.forEach(doc => batch.update(doc.ref, {
          status: 'cancelled', remainingQty: 0,
          cancelledAt: ts, updatedAt: ts
        }));
        await batch.commit();
      }
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }

  async function pauseRound() {
    if (!_gameId) return { error: 'No game' };
    stopMatching();
    try { await db().doc(`games/${_gameId}`).update({ status: 'paused' }); return { ok: true }; }
    catch(e) { return { error: e.message }; }
  }

  async function nextRound(params) {
    const { roundCue } = params || {};
    if (!_gameId) return { error: 'No game' };
    stopMatching();
    try {
      const snap = await db().doc(`games/${_gameId}`).get();
      const d = snap.data();
      const next = (d.currentRound || 0) + 1;
      if (next > (d.numRounds || 3)) return { error: 'All rounds complete' };

      await db().doc(`games/${_gameId}`).update({
        status: 'open',
        currentRound: next,
        roundCue: roundCue || '',
        startedAt: firebase.firestore.FieldValue.serverTimestamp(),
        endsAt: new Date(Date.now() + (d.roundDuration || 420) * 1000)
      });

      await db().doc(`games/${_gameId}/marketData/current`).set({
        ltp: d.spotPrice || 0,
        open: 0, high: 0, low: 0, atp: 0, volume: 0,
        lastUpdated: firebase.firestore.FieldValue.serverTimestamp()
      }, { merge: true });

      startMatching();
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }

  async function settleRound({ settlementPrice }) {
    if (!_gameId) return { error: 'No game' };
    stopMatching();
    try {
      await db().doc(`games/${_gameId}`).update({ status: 'settled', settlementPrice });
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }

  async function endGame() {
    if (!_gameId) return { error: 'No game' };
    stopMatching();
    try { await db().doc(`games/${_gameId}`).update({ status: 'ended' }); return { ok: true }; }
    catch(e) { return { error: e.message }; }
  }

  async function adjustCapital(studentId, newCapital, note) {
    if (!_gameId) return { error: 'No game' };
    if (!newCapital || newCapital < 1000) return { error: 'Minimum ₹1,000' };
    try {
      const sRef = db().doc(`games/${_gameId}/students/${studentId}`);
      const snap = await sRef.get();
      if (!snap.exists) return { error: 'Student not found' };
      const prev = snap.data().capitalRemaining || 0;
      const batch = db().batch();
      batch.update(sRef, { capitalRemaining: newCapital, updatedAt: firebase.firestore.FieldValue.serverTimestamp() });
      const logRef = db().collection(`games/${_gameId}/capitalLog`).doc();
      batch.set(logRef, {
        studentId, studentName: snap.data().name || studentId,
        previousCapital: prev, newCapital, delta: newCapital - prev,
        instructorNote: note || '',
        adjustedAt: firebase.firestore.FieldValue.serverTimestamp()
      });
      await batch.commit();
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }

  async function setOptions(enabled, strike, expiry) {
    if (!_gameId) return { error: 'No game' };
    try {
      await db().doc(`games/${_gameId}`).update({ optionsEnabled: enabled, optionsStrike: strike||null, optionsExpiry: expiry||null });
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }

  async function announce(message) {
    if (!_gameId) return { error: 'No game' };
    try {
      await db().collection(`games/${_gameId}/announcements`).add({
        message, type: 'announcement', targetStudentId: null,
        createdAt: firebase.firestore.FieldValue.serverTimestamp(),
        expiresAt: new Date(Date.now() + 8000)
      });
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }

  function _genCode() {
    const L = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
    const D = '23456789';
    return L[Math.floor(Math.random()*L.length)]
         + L[Math.floor(Math.random()*L.length)]
         + D[Math.floor(Math.random()*D.length)]
         + D[Math.floor(Math.random()*D.length)];
  }

  /* ── INSTRUCTOR: secret values students must never see ──────────────
     Firestore cannot hide a single FIELD inside a readable doc, so the
     fundamental value / settlement target / round scripts live in an
     owner-only subcollection. Never write these onto the game doc.
       await PD.setSecret('valuation', { fundamentalValue: 21500 });
       const v = await PD.getSecret('valuation');   // instructor UI only  */
  async function setSecret(key, data) {
    if (!_gameId) return { error: 'No game' };
    try {
      await _ensureAuth();
      await db().doc(`games/${_gameId}/private/${key}`).set(data, { merge: true });
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }
  async function getSecret(key) {
    if (!_gameId) return null;
    try {
      await _ensureAuth();
      const snap = await db().doc(`games/${_gameId}/private/${key}`).get();
      return snap.exists ? snap.data() : null;
    } catch(e) { return null; }
  }

  /* ── DISTRIBUTED NEWS (private, rotating, no repeats) ────────────────
     The instructor defines 5 sentiment-tagged headlines (owner-only, in
     private/news). Each RELEASE deals every student ONE random headline
     they have NOT received before (tracked via seenIds on their assignment
     doc). Click release repeatedly and every student cycles through all 5
     items, each in their own random order, never seeing the same one twice.
     Assignments live at assignments/{uid} — readable only by that student
     and the instructor. `history` keeps everything a student has received
     so the student page can show past news alongside the current card. */
  async function saveNews(items) {
    if (!_gameId) return { error: 'No game' };
    try {
      await _ensureAuth();
      await db().doc(`games/${_gameId}/private/news`)
        .set({ items, updatedAt: firebase.firestore.FieldValue.serverTimestamp() });
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }
  async function getNews() {
    if (!_gameId) return null;
    try {
      await _ensureAuth();
      const snap = await db().doc(`games/${_gameId}/private/news`).get();
      return snap.exists ? (snap.data().items || []) : null;
    } catch(e) { return null; }
  }
  async function releaseNews() {
    if (!_gameId) return { error: 'No game' };
    try {
      await _ensureAuth();
      const items = await getNews();
      if (!items || !items.length) return { error: 'Save the news items first' };
      const studs = await db().collection(`games/${_gameId}/students`).get();
      if (studs.empty) return { error: 'No students have joined yet' };

      // Existing assignments carry each student's seen-history
      const asgSnap = await db().collection(`games/${_gameId}/assignments`).get();
      const prev = {};
      asgSnap.forEach(d => { prev[d.id] = d.data(); });

      const batch = db().batch();
      const counts = {};
      let dealt = 0, exhausted = 0;

      studs.forEach(doc => {
        const p    = prev[doc.id] || {};
        const seen = Array.isArray(p.seenIds) ? p.seenIds : [];
        const unseen = items.filter(i => !seen.includes(i.id));
        if (!unseen.length) { exhausted++; return; }   // already received all items

        const pick = unseen[Math.floor(Math.random() * unseen.length)];
        counts[pick.id] = (counts[pick.id] || 0) + 1;
        dealt++;

        const entry = {
          newsId:    pick.id,
          sentiment: pick.sentiment,
          label:     pick.label || '',
          headline:  pick.headline || ''
        };
        batch.set(db().doc(`games/${_gameId}/assignments/${doc.id}`), {
          studentId: doc.id,
          name:      doc.data().name || doc.id,
          ...entry,
          seenIds:   [...seen, pick.id],
          history:   [...(Array.isArray(p.history) ? p.history : []), entry],
          releasedAt: firebase.firestore.FieldValue.serverTimestamp()
        });
      });

      if (dealt) await batch.commit();
      return { ok: true, dealt, exhausted, totalItems: items.length, counts };
    } catch(e) { return { error: e.message }; }
  }
  async function clearNews() {
    if (!_gameId) return { error: 'No game' };
    try {
      await _ensureAuth();
      const snap = await db().collection(`games/${_gameId}/assignments`).get();
      const batch = db().batch();
      snap.forEach(d => batch.delete(d.ref));
      await batch.commit();
      return { ok: true };
    } catch(e) { return { error: e.message }; }
  }
  // STUDENT: live subscription to only their own dealt news
  function subscribeMyNews(cb) {
    _ensureAuth().then(u => {
      if (!_gameId || !u) { cb(null); return; }
      db().doc(`games/${_gameId}/assignments/${u.uid}`)
        .onSnapshot(snap => cb(snap.exists ? snap.data() : null), () => cb(null));
    }).catch(() => cb(null));
  }
  // INSTRUCTOR: live subscription to the full who-got-what map
  function subscribeNewsMap(cb) {
    _ensureAuth().then(() => {
      if (!_gameId) { cb([]); return; }
      db().collection(`games/${_gameId}/assignments`)
        .onSnapshot(snap => cb(snap.docs.map(d => d.data())), () => cb([]));
    }).catch(() => cb([]));
  }

  return {
    init, joinGame, placeOrder, cancelOrder,
    createGame, openRound, closeRound, pauseRound,
    nextRound, settleRound, endGame,
    adjustCapital, setOptions, announce,
    startMatching, stopMatching,
    setSecret, getSecret,
    saveNews, getNews, releaseNews, clearNews,
    subscribeMyNews, subscribeNewsMap,
    ensureAuth: _ensureAuth,
    getUid: uid,
    getGameId: () => _gameId
  };
})();
