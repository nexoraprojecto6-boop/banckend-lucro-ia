// ============================================================
// NEXORA — Copy Trader: painel do utilizador (backend-driven)
//
// GET /api/copy/panel devolve TUDO o que o ecrã precisa. O frontend
// não decide nada: lê `step` para saber que ecrã mostrar, desenha os
// blocos que vierem preenchidos, mostra `messages` e liga os botões
// às rotas de `actions`. Volta a pedir o painel a cada `refreshAfterMs`.
//
// step:
//   pat_required   → só o formulário do PAT
//   pat_invalid    → PAT revogado/expirado: pedir um novo
//   choose_master  → lista de traders mestre para escolher
//   following      → a seguir um mestre: estado, resultados, histórico
//   master         → o próprio utilizador é trader mestre (um ou mais perfis)
//
// Saldo e resultados vêm da Deriv com o PAT do utilizador:
//   saldo      → GET /trading/v1/options/accounts (REST)
//   resultados → profit_table (WebSocket com OTP, ligação curta)
// Ambos ficam em cache 20 s por utilizador para não gastar OTPs.
// ============================================================

import { WebSocket } from 'ws'
import logger from '@utils/logger.js'
import { UserService } from '@services/user.service.js'
import {
  CopyService, DerivPat, DerivPatError,
  type CopyHistoryEntry, type CopyMaster, type PatInfo, type AccountType,
} from './copy.service.js'

const CACHE_MS           = 20_000
const REFRESH_AFTER_MS   = 15_000
const PROFIT_TIMEOUT_MS  = 7_000
const RECENT_LIMIT       = 20
const HISTORY_WINDOW     = 100

// ─── Tipos do painel ──────────────────────────────────────────

export type PanelStep = 'pat_required' | 'pat_invalid' | 'choose_master' | 'following' | 'master'

export interface PanelAction {
  id: string
  label: string
  method: 'GET' | 'POST' | 'DELETE'
  path: string
  body?: Record<string, string>          // campo → tipo esperado (para o frontend montar o formulário)
  confirm?: string                       // texto de confirmação antes de executar
}

export interface PanelMessage {
  level: 'info' | 'success' | 'warning' | 'error'
  text: string
}

export interface PanelMasterCard {
  id: string
  displayName: string
  position: number
  confidence: number | null
  profitTotal: number | null
  currency: string
  accountType: string
  followers: number
  copiedTrades: number
  lastTradeAt: number | null
}

export interface PanelTrade {
  at: number
  contractType: string
  symbol: string
  stake: number
  contractId: number | null
  status: 'open' | 'won' | 'lost' | 'failed'
  profit: number | null
  error: string | null
}

export interface PanelSummary {
  copies: number
  executed: number
  failed: number
  open: number
  wins: number
  losses: number
  winRate: number | null                 // % sobre os fechados
  stakeTotal: number
  profit: number | null                  // null se a Deriv não respondeu
}

export interface CopyPanel {
  success: true
  generatedAt: number
  refreshAfterMs: number
  step: PanelStep
  user: { name: string; email: string }
  account: {
    accountId: string
    accountType: string
    currency: string
    balance: number | null
    patLast4: string
    patStatus: 'valid' | 'invalid'
  } | null
  // Contas do PAT guardado (só no step "master"), para trocar sem novo PAT.
  accountOptions: Array<{ account_id: string; account_type: AccountType; currency: string; balance: number | null }> | null
  following: {
    master: PanelMasterCard
    masterAvailable: boolean
    stakeMode: 'mirror' | 'fixed'
    stake: number | null
    since: number
    waitingFirstCopy: boolean
  } | null
  masterView: {
    masterId: string
    displayName: string
    position: number
    active: boolean
    status: string
    followers: number
    copiedTrades: number
    lastTradeAt: number | null
  } | null
  summary: PanelSummary | null
  recent: PanelTrade[]
  masters: PanelMasterCard[]
  messages: PanelMessage[]
  actions: PanelAction[]
}

// ─── Ações (rotas que o frontend chama) ───────────────────────

const ACTIONS = {
  submitPat: {
    id: 'submit_pat', label: 'Guardar PAT', method: 'POST', path: '/api/copy/pat',
    body: { token: 'string', accountId: 'string?' },
  },
  removePat: {
    id: 'remove_pat', label: 'Remover PAT', method: 'DELETE', path: '/api/copy/pat',
    confirm: 'Remover o PAT? Deixas de copiar operações.',
  },
  follow: {
    id: 'follow', label: 'Copiar este trader', method: 'POST', path: '/api/copy/follow',
    body: { masterId: 'string', stake: 'number?' },
  },
  changeStake: {
    id: 'change_stake', label: 'Alterar valor por operação', method: 'POST', path: '/api/copy/follow',
    body: { masterId: 'string', stake: 'number?' },
  },
  unfollow: {
    id: 'unfollow', label: 'Parar de copiar', method: 'POST', path: '/api/copy/unfollow',
    confirm: 'Parar de copiar este trader? Operações já abertas continuam até fechar.',
  },
  switchAccount: {
    id: 'switch_account', label: 'Trocar conta de operação', method: 'POST', path: '/api/copy/account',
    body: { accountId: 'string' },
    confirm: 'Trocar a conta de operação? Os teus seguidores mantêm-se e passam a copiar a conta nova.',
  },
  history: {
    id: 'history', label: 'Ver histórico completo', method: 'GET', path: '/api/copy/history?limit=100',
  },
} satisfies Record<string, PanelAction>

// ─── Dados da Deriv (saldo + resultados), com cache ───────────

interface DerivSnapshot {
  at: number
  balance: number | null
  results: Map<number, number> | null    // contractId → lucro (só contratos fechados)
  accounts: NonNullable<CopyPanel['accountOptions']>
  patRejected: boolean
}

const snapshots = new Map<string, DerivSnapshot>()
const inflight = new Map<string, Promise<DerivSnapshot>>()

/** Esquece o saldo/resultados em cache (ex.: depois de trocar de conta). */
export function clearPanelCache(userId: string): void {
  snapshots.delete(userId)
}

async function fetchProfitTable(accountId: string, token: string, sinceEpoch: number): Promise<Map<number, number> | null> {
  const url = await DerivPat.getOtpUrl(accountId, token)
  return new Promise((resolve) => {
    const ws = new WebSocket(url)
    let done = false
    const finish = (value: Map<number, number> | null) => {
      if (done) return
      done = true
      clearTimeout(timer)
      ws.removeAllListeners()
      ws.on('error', () => { /* a fechar */ })
      try { ws.close() } catch { /* ignorar */ }
      resolve(value)
    }
    const timer = setTimeout(() => finish(null), PROFIT_TIMEOUT_MS)

    ws.on('open', () => {
      ws.send(JSON.stringify({
        profit_table: 1, limit: 500, sort: 'DESC', date_from: String(sinceEpoch), req_id: 1,
      }))
    })
    ws.on('message', (raw) => {
      let msg: Record<string, any>
      try { msg = JSON.parse(raw.toString()) } catch { return }
      if (msg.msg_type !== 'profit_table') return
      if (msg.error) {
        logger.warn('[CopyPanel] profit_table falhou', { accountId, error: msg.error })
        return finish(null)
      }
      const map = new Map<number, number>()
      for (const t of (msg.profit_table?.transactions ?? []) as Array<Record<string, unknown>>) {
        const id = Number(t.contract_id)
        const buy = Number(t.buy_price)
        const sell = Number(t.sell_price)
        if (id && Number.isFinite(buy) && Number.isFinite(sell)) map.set(id, +(sell - buy).toFixed(2))
      }
      finish(map)
    })
    ws.on('error', () => finish(null))
    ws.on('close', () => finish(null))
  })
}

async function loadSnapshot(userId: string, pat: PatInfo & { token: string }, sinceEpoch: number): Promise<DerivSnapshot> {
  const snap: DerivSnapshot = { at: Date.now(), balance: null, results: null, accounts: [], patRejected: false }

  try {
    const accounts = await DerivPat.getAccounts(pat.token)
    const acc = accounts.find((a) => a.account_id === pat.accountId)
    snap.balance = acc ? Number(acc.balance) : null
    snap.accounts = accounts
      .filter((a) => a.status === 'active')
      .map((a) => ({ account_id: a.account_id, account_type: a.account_type, currency: a.currency, balance: Number(a.balance) }))
  } catch (err) {
    // 400 = PAT recusado pela Deriv (401/403). Outros erros são temporários.
    if (err instanceof DerivPatError && err.statusCode === 400) {
      snap.patRejected = true
      return snap
    }
    logger.warn('[CopyPanel] Saldo indisponível', { userId, err: (err as Error).message })
  }

  if (sinceEpoch > 0) {
    try {
      snap.results = await fetchProfitTable(pat.accountId, pat.token, sinceEpoch)
    } catch (err) {
      logger.warn('[CopyPanel] Resultados indisponíveis', { userId, err: (err as Error).message })
    }
  }
  return snap
}

async function getSnapshot(userId: string, pat: PatInfo & { token: string }, sinceEpoch: number): Promise<DerivSnapshot> {
  const cached = snapshots.get(userId)
  if (cached && Date.now() - cached.at < CACHE_MS) return cached
  const running = inflight.get(userId)
  if (running) return running

  const p = loadSnapshot(userId, pat, sinceEpoch)
    .then((s) => { snapshots.set(userId, s); return s })
    .finally(() => inflight.delete(userId))
  inflight.set(userId, p)
  return p
}

// ─── Montagem ─────────────────────────────────────────────────

async function masterCard(m: CopyMaster): Promise<PanelMasterCard> {
  const stats = await CopyService.getMasterStats(m.id)
  return {
    id: m.id,
    displayName: m.displayName,
    position: m.position,
    confidence: m.confidence,
    profitTotal: m.profitTotal,
    currency: m.currency,
    accountType: m.accountType,
    followers: stats.followers,
    copiedTrades: stats.copiedTrades,
    lastTradeAt: stats.lastTradeAt,
  }
}

function toTrade(e: CopyHistoryEntry, results: Map<number, number> | null): PanelTrade {
  if (!e.ok || !e.contractId) {
    return {
      at: e.at, contractType: e.contractType, symbol: e.symbol, stake: e.stake,
      contractId: null, status: 'failed', profit: null, error: e.error ?? 'Não executada',
    }
  }
  const profit = results?.get(e.contractId)
  const status: PanelTrade['status'] = profit === undefined ? 'open' : profit > 0 ? 'won' : 'lost'
  return {
    at: e.at, contractType: e.contractType, symbol: e.symbol, stake: e.stake,
    contractId: e.contractId, status, profit: profit ?? null, error: null,
  }
}

function summarize(trades: PanelTrade[], resultsAvailable: boolean): PanelSummary {
  const executed = trades.filter((t) => t.status !== 'failed')
  const wins = trades.filter((t) => t.status === 'won').length
  const losses = trades.filter((t) => t.status === 'lost').length
  const closed = wins + losses
  return {
    copies: trades.length,
    executed: executed.length,
    failed: trades.length - executed.length,
    open: trades.filter((t) => t.status === 'open').length,
    wins,
    losses,
    winRate: closed > 0 ? Math.round((wins / closed) * 1000) / 10 : null,
    stakeTotal: +executed.reduce((s, t) => s + t.stake, 0).toFixed(2),
    profit: resultsAvailable ? +trades.reduce((s, t) => s + (t.profit ?? 0), 0).toFixed(2) : null,
  }
}

export async function buildCopyPanel(userId: string): Promise<CopyPanel> {
  const user = await UserService.findById(userId)
  const panel: CopyPanel = {
    success: true,
    generatedAt: Date.now(),
    refreshAfterMs: REFRESH_AFTER_MS,
    step: 'pat_required',
    user: { name: user?.fullName ?? '', email: user?.email ?? '' },
    account: null,
    accountOptions: null,
    following: null,
    masterView: null,
    summary: null,
    recent: [],
    masters: [],
    messages: [],
    actions: [],
  }

  // ── 1) PAT ──
  const patInfo = await CopyService.getPatInfo(userId)
  if (!patInfo) {
    panel.messages.push({ level: 'info', text: 'Para copiar traders, liga a tua conta Deriv com um PAT (Personal Access Token) com permissão "trade".' })
    panel.actions.push(ACTIONS.submitPat)
    return panel
  }

  const account: NonNullable<CopyPanel['account']> = {
    accountId: patInfo.accountId,
    accountType: patInfo.accountType,
    currency: patInfo.currency,
    balance: null,
    patLast4: patInfo.last4,
    patStatus: patInfo.status,
  }
  panel.account = account

  let pat: PatInfo & { token: string }
  try {
    pat = await CopyService.requirePat(userId)
  } catch {
    panel.step = 'pat_invalid'
    panel.messages.push({ level: 'error', text: 'O teu PAT deixou de funcionar (revogado ou expirado). Envia um PAT novo para voltar a copiar.' })
    panel.actions.push(ACTIONS.submitPat, ACTIONS.removePat)
    return panel
  }

  // ── 2) Histórico + dados da Deriv ──
  const history = await CopyService.getHistory(userId, HISTORY_WINDOW)
  const oldest = history.length ? history[history.length - 1].at : 0
  const sinceEpoch = oldest ? Math.floor(oldest / 1000) - 60 : 0
  const snap = await getSnapshot(userId, pat, sinceEpoch)

  if (snap.patRejected) {
    snapshots.delete(userId)
    await CopyService.markPatInvalid(userId)
    panel.step = 'pat_invalid'
    account.patStatus = 'invalid'
    panel.messages.push({ level: 'error', text: 'A Deriv recusou o teu PAT. Cria um novo com permissão "trade" e envia-o aqui.' })
    panel.actions.push(ACTIONS.submitPat, ACTIONS.removePat)
    return panel
  }
  account.balance = snap.balance

  const trades = history.map((e) => toTrade(e, snap.results))
  panel.recent = trades.slice(0, RECENT_LIMIT)
  if (history.length) panel.summary = summarize(trades, snap.results !== null)
  if (history.length && snap.results === null) {
    panel.messages.push({ level: 'warning', text: 'Resultados das operações temporariamente indisponíveis. A atualizar…' })
  }

  // ── 3) É trader mestre? (pode ter vários perfis na mesma conta) ──
  const ownMasters = await CopyService.findMastersByUser(userId)
  if (ownMasters.length) {
    const all = await Promise.all(ownMasters.map((m) => CopyService.getMasterStats(m.id)))
    const active = ownMasters.some((m) => m.active)
    const followers = all.reduce((s, x) => s + x.followers, 0)
    panel.step = 'master'
    panel.masterView = {
      masterId: ownMasters[0].id,
      displayName: ownMasters.map((m) => m.displayName).join(' · '),
      position: Math.min(...ownMasters.map((m) => m.position)),
      active,
      status: ownMasters.every((m) => m.status === 'ok') ? 'ok' : 'pat_invalid',
      followers,
      copiedTrades: all.reduce((s, x) => s + x.copiedTrades, 0),
      lastTradeAt: all.reduce<number | null>((a, x) => (x.lastTradeAt && (!a || x.lastTradeAt > a) ? x.lastTradeAt : a), null),
    }
    panel.messages.push(active
      ? { level: 'success', text: `És trader mestre. As tuas operações são copiadas por ${followers} seguidor(es).` }
      : { level: 'warning', text: 'És trader mestre, mas estás inativo. O admin tem de te ativar.' })
    panel.accountOptions = snap.accounts
    panel.actions.push(ACTIONS.submitPat)
    if (snap.accounts.length > 1) panel.actions.push(ACTIONS.switchAccount)
    return panel
  }

  // ── 4) Lista de mestres (qualquer tipo de conta: o seguidor copia na sua) ──
  const available = (await CopyService.listMasters()).filter((m) => m.active && m.status === 'ok')
  panel.masters = await Promise.all(available.map(masterCard))

  // ── 5) A seguir alguém? ──
  const follow = await CopyService.getFollow(userId)
  const followed = follow ? await CopyService.getMaster(follow.masterId) : null

  if (follow && followed) {
    const masterAvailable = followed.active && followed.status === 'ok'
    panel.step = 'following'
    const waitingFirstCopy = !history.some((h) => h.masterId === followed.id && h.at >= follow.since)
    panel.following = {
      master: await masterCard(followed),
      masterAvailable,
      stakeMode: follow.stake === null ? 'mirror' : 'fixed',
      stake: follow.stake,
      since: follow.since,
      waitingFirstCopy,
    }
    if (!masterAvailable) {
      panel.messages.push({ level: 'warning', text: `${followed.displayName} está em pausa. Nenhuma operação é copiada até voltar, ou escolhe outro trader.` })
    } else if (waitingFirstCopy) {
      panel.messages.push({ level: 'info', text: `A aguardar a próxima operação de ${followed.displayName}. Será copiada automaticamente.` })
    }
    if (snap.balance !== null && follow.stake !== null && snap.balance < follow.stake) {
      panel.messages.push({ level: 'warning', text: 'Saldo inferior ao valor por operação. As próximas cópias vão falhar.' })
    }
    panel.actions.push(ACTIONS.changeStake, ACTIONS.unfollow, ACTIONS.follow, ACTIONS.history, ACTIONS.removePat)
    return panel
  }

  // ── 6) Escolher mestre ──
  panel.step = 'choose_master'
  panel.messages.push(panel.masters.length
    ? { level: 'info', text: 'Escolhe um trader para copiar. As operações dele são feitas na tua conta (demo ou real), seja qual for a conta em que ele opera.' }
    : { level: 'info', text: 'Ainda não há traders disponíveis. Volta mais tarde.' })
  panel.actions.push(ACTIONS.follow, ACTIONS.removePat)
  if (history.length) panel.actions.push(ACTIONS.history)
  return panel
}
