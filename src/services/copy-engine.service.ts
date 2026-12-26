// ============================================================
// NEXORA — Copy Trader: motor de cópia
//
// Para cada CONTA Deriv de trader mestre com pelo menos um perfil ativo:
//   1) POST /trading/v1/options/accounts/{accountId}/otp com o PAT do mestre
//   2) liga ao URL devolvido e subscreve { transaction: 1, subscribe: 1 }
//   3) em cada compra (action = "buy") lê o contrato com
//      proposal_open_contract e monta os mesmos parâmetros
//   4) replica nos seguidores com bulk-purchase (máx. 100 contas por pedido),
//      agrupados por tipo de conta + moeda + valor de entrada
//
// A mesma conta pode ter vários perfis de mestre (nomes/posições diferentes):
// há UMA escuta por conta, e cada compra é copiada para os seguidores de
// todos os perfis dessa conta (cada seguidor copia só o perfil que escolheu).
//
// O tipo de conta do mestre (demo/real) não limita nada: cada seguidor copia
// na sua própria conta (demo ou real), via bulk-purchase/{tipo da conta dele}.
//
// Não importa onde o mestre opera (app, bot, site da Deriv): tudo o que for
// comprado na conta dele é copiado.
//
// ⚠️ Corre UMA instância do backend. Com várias instâncias cada uma copiaria
// as mesmas compras (compras duplicadas nos seguidores).
// ============================================================

import { WebSocket } from 'ws'
import logger from '@utils/logger.js'
import {
  CopyService, DerivPat, DerivPatError,
  type CopyMaster, type FollowerTarget, type AccountType,
} from './copy.service.js'

const PING_MS            = 30_000
const STALE_MS           = 75_000      // sem mensagens → religa
const RECONNECT_BASE_MS  = 1_000
const RECONNECT_MAX_MS   = 60_000
const POC_TIMEOUT_MS     = 6_000
const ENTRY_SPOT_WAIT_MS = 1_500       // barreiras relativas precisam do entry_spot
const BULK_MAX           = 100
const SEEN_MAX           = 500

const DIGIT_BARRIER = new Set(['DIGITMATCH', 'DIGITDIFF', 'DIGITOVER', 'DIGITUNDER'])
const NO_BARRIER    = new Set(['DIGITEVEN', 'DIGITODD', 'CALL', 'PUT', 'ACCU', 'MULTUP', 'MULTDOWN'])

type Poc = Record<string, any>

// ─── Parâmetros do contrato a partir do contrato do mestre ────

function durationFrom(poc: Poc): { duration: number; duration_unit: string } | null {
  if (Number(poc.tick_count) > 0) return { duration: Number(poc.tick_count), duration_unit: 't' }
  const start = Number(poc.date_start)
  const end   = Number(poc.date_expiry)
  if (!start || !end || end <= start) return null
  const secs = end - start
  if (secs % 86_400 === 0) return { duration: secs / 86_400, duration_unit: 'd' }
  if (secs % 3_600 === 0)  return { duration: secs / 3_600,  duration_unit: 'h' }
  if (secs % 60 === 0)     return { duration: secs / 60,     duration_unit: 'm' }
  return { duration: secs, duration_unit: 's' }
}

function relative(barrier: unknown, entrySpot: unknown): string | null {
  const b = Number(barrier)
  const s = Number(entrySpot)
  if (!Number.isFinite(b) || !Number.isFinite(s)) return null
  const diff = b - s
  const decimals = Math.max(
    String(barrier).split('.')[1]?.length ?? 0,
    String(entrySpot).split('.')[1]?.length ?? 0,
  )
  const txt = Math.abs(diff).toFixed(decimals)
  return `${diff >= 0 ? '+' : '-'}${txt}`
}

/** Devolve os parâmetros (sem amount/currency) ou o motivo de não copiar. */
function buildParams(poc: Poc): { params: Record<string, unknown> } | { skip: string } {
  const type = String(poc.contract_type ?? '')
  const symbol = String(poc.underlying_symbol ?? '')
  if (!type || !symbol) return { skip: 'Contrato sem tipo/símbolo' }

  const params: Record<string, unknown> = { basis: 'stake', contract_type: type, underlying_symbol: symbol }

  if (type === 'ACCU') {
    if (!poc.growth_rate) return { skip: 'Accumulator sem growth_rate' }
    params.growth_rate = Number(poc.growth_rate)
    return { params }
  }

  if (type === 'MULTUP' || type === 'MULTDOWN') {
    if (!poc.multiplier) return { skip: 'Multiplier sem valor de multiplicador' }
    params.multiplier = Number(poc.multiplier)
    return { params }
  }

  const dur = durationFrom(poc)
  if (!dur) return { skip: 'Não foi possível obter a duração' }
  Object.assign(params, dur)

  if (DIGIT_BARRIER.has(type)) {
    if (poc.barrier === null || poc.barrier === undefined) return { skip: 'Contrato de dígitos sem barreira' }
    params.barrier = String(poc.barrier)
    return { params }
  }

  if (poc.high_barrier && poc.low_barrier) {
    const hi = relative(poc.high_barrier, poc.entry_spot)
    const lo = relative(poc.low_barrier, poc.entry_spot)
    if (!hi || !lo) return { skip: 'Sem entry_spot para calcular as barreiras' }
    params.barrier = hi
    params.barrier2 = lo
    return { params }
  }

  if (poc.barrier !== null && poc.barrier !== undefined && poc.barrier !== '') {
    // Rise/Fall: a "barreira" é o próprio entry spot → não se envia.
    if ((type === 'CALL' || type === 'PUT') && Number(poc.barrier) === Number(poc.entry_spot)) return { params }
    if (NO_BARRIER.has(type) && poc.entry_spot === undefined) return { params }
    const rel = relative(poc.barrier, poc.entry_spot)
    if (!rel) return { skip: 'Sem entry_spot para calcular a barreira' }
    params.barrier = rel
  }
  return { params }
}

function needsEntrySpot(poc: Poc): boolean {
  const type = String(poc.contract_type ?? '')
  if (DIGIT_BARRIER.has(type) || type === 'ACCU' || type === 'MULTUP' || type === 'MULTDOWN') return false
  const hasBarrier = poc.barrier || poc.high_barrier || poc.low_barrier
  return Boolean(hasBarrier) && (poc.entry_spot === null || poc.entry_spot === undefined)
}

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms))

// ─── Escuta de uma conta de trader mestre ─────────────────────

class MasterListener {
  private ws: WebSocket | null = null
  private stopped = false
  private attempts = 0
  private pingTimer: NodeJS.Timeout | null = null
  private reconnectTimer: NodeJS.Timeout | null = null
  private lastMessageAt = 0
  private reqId = 1
  private pending = new Map<number, (msg: Poc) => void>()
  private seen = new Set<number>()

  /** `masters` = perfis ativos que partilham esta conta Deriv (mesmo utilizador/PAT). */
  constructor(public masters: CopyMaster[], private token: string) {}

  private get accountId(): string { return this.masters[0].accountId }
  private get userId(): string { return this.masters[0].userId }

  start(): void {
    this.stopped = false
    void this.connect()
  }

  stop(): void {
    this.stopped = true
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer)
    this.reconnectTimer = null
    this.closeSocket()
  }

  private closeSocket(): void {
    if (this.pingTimer) clearInterval(this.pingTimer)
    this.pingTimer = null
    for (const resolve of this.pending.values()) resolve({ error: { message: 'Ligação fechada' } })
    this.pending.clear()
    const ws = this.ws
    this.ws = null
    if (!ws) return
    ws.removeAllListeners()
    ws.on('error', () => { /* esperado ao fechar */ })
    try { ws.terminate() } catch { /* ignorar */ }
  }

  private scheduleReconnect(): void {
    if (this.stopped || this.reconnectTimer) return
    const delay = Math.min(RECONNECT_BASE_MS * 2 ** this.attempts, RECONNECT_MAX_MS)
    this.attempts++
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null
      void this.connect()
    }, delay)
  }

  private async connect(): Promise<void> {
    if (this.stopped) return
    this.closeSocket()

    let url: string
    try {
      url = await DerivPat.getOtpUrl(this.accountId, this.token)
    } catch (err) {
      if (err instanceof DerivPatError && err.statusCode === 401) {
        logger.error('[CopyEngine] PAT do mestre inválido — a parar', { accountId: this.accountId })
        for (const m of this.masters) await CopyService.setMasterStatus(m.id, 'pat_invalid')
        await CopyService.markPatInvalid(this.userId)
        this.stopped = true
        return
      }
      logger.warn('[CopyEngine] Falha ao obter OTP, nova tentativa', { accountId: this.accountId, err: (err as Error).message })
      this.scheduleReconnect()
      return
    }
    if (this.stopped) return

    const ws = new WebSocket(url)
    this.ws = ws

    ws.on('open', () => {
      this.attempts = 0
      this.lastMessageAt = Date.now()
      ws.send(JSON.stringify({ transaction: 1, subscribe: 1, req_id: this.nextReqId() }))
      this.pingTimer = setInterval(() => {
        if (Date.now() - this.lastMessageAt > STALE_MS) {
          logger.warn('[CopyEngine] Ligação parada, a religar', { accountId: this.accountId })
          this.closeSocket()
          this.scheduleReconnect()
          return
        }
        if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ ping: 1 }))
      }, PING_MS)
      logger.info('[CopyEngine] A escutar conta de mestre', { accountId: this.accountId, perfis: this.masters.length })
    })

    ws.on('message', (raw) => {
      this.lastMessageAt = Date.now()
      let msg: Poc
      try { msg = JSON.parse(raw.toString()) } catch { return }

      const rid = Number(msg.req_id)
      if (rid && this.pending.has(rid)) {
        const resolve = this.pending.get(rid)!
        this.pending.delete(rid)
        resolve(msg)
        return
      }

      if (msg.msg_type === 'transaction' && msg.error) {
        logger.error('[CopyEngine] Erro na subscrição de transações', { accountId: this.accountId, error: msg.error })
        return
      }

      const tx = msg.transaction
      if (msg.msg_type === 'transaction' && tx?.action === 'buy' && tx.contract_id) {
        void this.handleBuy(Number(tx.contract_id)).catch((err) =>
          logger.error('[CopyEngine] Falha ao copiar compra', { accountId: this.accountId, err: (err as Error).message }),
        )
      }
    })

    ws.on('close', () => {
      if (this.ws !== ws) return
      this.closeSocket()
      this.scheduleReconnect()
    })

    ws.on('error', (err) => {
      logger.warn('[CopyEngine] Erro na ligação do mestre', { accountId: this.accountId, err: err.message })
    })
  }

  private nextReqId(): number {
    this.reqId = this.reqId >= 1_000_000 ? 1 : this.reqId + 1
    return this.reqId
  }

  private request(payload: Record<string, unknown>): Promise<Poc> {
    const ws = this.ws
    if (!ws || ws.readyState !== WebSocket.OPEN) return Promise.resolve({ error: { message: 'Sem ligação' } })
    const req_id = this.nextReqId()
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.pending.delete(req_id)
        resolve({ error: { message: 'Tempo esgotado' } })
      }, POC_TIMEOUT_MS)
      this.pending.set(req_id, (msg) => { clearTimeout(timer); resolve(msg) })
      ws.send(JSON.stringify({ ...payload, req_id }))
    })
  }

  private async readContract(contractId: number): Promise<Poc | null> {
    let msg = await this.request({ proposal_open_contract: 1, contract_id: contractId })
    let poc: Poc | undefined = msg.proposal_open_contract
    if (poc && needsEntrySpot(poc)) {
      await sleep(ENTRY_SPOT_WAIT_MS)
      msg = await this.request({ proposal_open_contract: 1, contract_id: contractId })
      poc = msg.proposal_open_contract ?? poc
    }
    if (!poc) {
      logger.warn('[CopyEngine] Não foi possível ler o contrato do mestre', { contractId, error: msg.error })
      return null
    }
    return poc
  }

  private async handleBuy(contractId: number): Promise<void> {
    if (this.seen.has(contractId)) return
    this.seen.add(contractId)
    if (this.seen.size > SEEN_MAX) this.seen.delete(this.seen.values().next().value as number)

    // Seguidores de todos os perfis desta conta (cada um traz o seu masterId).
    const followers = (await Promise.all(
      this.masters.map((m) => CopyService.getFollowerTargets(m)),
    )).flat()
    if (followers.length === 0) return

    const poc = await this.readContract(contractId)
    if (!poc) return

    const built = buildParams(poc)
    const masterStake = Number(poc.buy_price)
    const contractType = String(poc.contract_type ?? '')
    const symbol = String(poc.underlying_symbol ?? '')

    if ('skip' in built) {
      logger.warn('[CopyEngine] Compra não copiada', { accountId: this.accountId, contractId, reason: built.skip })
      await Promise.all(followers.map((f) => CopyService.addHistory(f.userId, {
        at: Date.now(), masterId: f.masterId, masterContractId: contractId,
        contractType, symbol, stake: f.stake ?? masterStake, ok: false, error: built.skip,
      })))
      return
    }

    // Agrupa por tipo de conta + moeda + valor (um bulk-purchase por grupo).
    // O tipo de conta é o do SEGUIDOR: demo copia para demo, real para real.
    const groups = new Map<string, { accountType: AccountType; currency: string; stake: number; list: FollowerTarget[] }>()
    for (const f of followers) {
      const stake = f.stake ?? masterStake
      if (!Number.isFinite(stake) || stake <= 0) continue
      const key = `${f.accountType}|${f.currency}|${stake}`
      if (!groups.has(key)) groups.set(key, { accountType: f.accountType, currency: f.currency, stake, list: [] })
      groups.get(key)!.list.push(f)
    }

    for (const g of groups.values()) {
      for (let i = 0; i < g.list.length; i += BULK_MAX) {
        const chunk = g.list.slice(i, i + BULK_MAX)
        await this.purchase(contractId, contractType, symbol, g, chunk, {
          ...built.params, amount: g.stake, currency: g.currency,
        })
      }
    }

    for (const masterId of new Set(followers.map((f) => f.masterId))) {
      await CopyService.recordMasterTrade(masterId)
    }
  }

  private async purchase(
    masterContractId: number,
    contractType: string,
    symbol: string,
    group: { accountType: AccountType; stake: number },
    chunk: FollowerTarget[],
    params: Record<string, unknown>,
  ): Promise<void> {
    let result: Awaited<ReturnType<typeof DerivPat.bulkPurchase>>
    try {
      result = await DerivPat.bulkPurchase(group.accountType, params, chunk.map((f) => ({ account_id: f.accountId, token: f.token })))
    } catch (err) {
      result = { status: 0, transactions: [], error: (err as Error).message }
    }

    logger.info('[CopyEngine] bulk-purchase', {
      accountId: this.accountId, masterContractId, accounts: chunk.length, status: result.status,
    })

    await Promise.all(chunk.map(async (f, idx) => {
      const tx = result.transactions.find((t) => t.account_id === f.accountId) ?? result.transactions[idx]
      const txError = (tx?.error as { message?: string; code?: string } | undefined)
      const contractId = Number(tx?.contract_id ?? (tx?.buy as { contract_id?: number } | undefined)?.contract_id)
      const ok = !!tx && !txError && !result.error && Number.isFinite(contractId) && contractId > 0
      const error = ok ? undefined : (txError?.message ?? result.error ?? 'Compra não confirmada pela Deriv')

      await CopyService.addHistory(f.userId, {
        at: Date.now(), masterId: f.masterId, masterContractId,
        contractType, symbol, stake: group.stake, ok,
        contractId: ok ? contractId : undefined, error,
      })

      // PAT do seguidor revogado/inválido → deixa de seguir.
      if (!ok && /token|unauthori[sz]ed|permission|scope|InvalidToken/i.test(`${txError?.code ?? ''} ${error ?? ''}`)) {
        await CopyService.markPatInvalid(f.userId)
      }
    }))
  }
}

// ─── Gestor ───────────────────────────────────────────────────

// Chave = accountId da conta do mestre (uma escuta por conta, vários perfis).
const listeners = new Map<string, { listener: MasterListener; signature: string }>()
let syncing: Promise<void> | null = null
let syncAgain = false

async function doSync(): Promise<void> {
  const masters = (await CopyService.listMasters()).filter((m) => m.active && m.status === 'ok')

  // Perfis agrupados pela conta Deriv de onde copiam.
  const byAccount = new Map<string, CopyMaster[]>()
  for (const m of masters) {
    const group = byAccount.get(m.accountId) ?? []
    group.push(m)
    byAccount.set(m.accountId, group)
  }

  for (const [accountId, entry] of listeners) {
    if (!byAccount.has(accountId)) {
      entry.listener.stop()
      listeners.delete(accountId)
      logger.info('[CopyEngine] Conta de mestre parada', { accountId })
    }
  }

  for (const [accountId, group] of byAccount) {
    let token: string
    let signature: string
    try {
      const pat = await CopyService.requirePat(group[0].userId)
      if (pat.accountId !== accountId) continue
      token = pat.token
      signature = `${pat.accountId}|${pat.updatedAt}`
    } catch {
      for (const m of group) await CopyService.setMasterStatus(m.id, 'pat_invalid')
      listeners.get(accountId)?.listener.stop()
      listeners.delete(accountId)
      continue
    }

    const current = listeners.get(accountId)
    if (current && current.signature === signature) {
      current.listener.masters = group      // perfis novos/pausados/renomeados não exigem religar
      continue
    }
    current?.listener.stop()
    const listener = new MasterListener(group, token)
    listeners.set(accountId, { listener, signature })
    listener.start()
  }
}

export const CopyEngine = {
  /** Arranca/para escutas conforme os mestres ativos. Seguro chamar várias vezes. */
  async sync(): Promise<void> {
    if (syncing) { syncAgain = true; return syncing }
    syncing = (async () => {
      do {
        syncAgain = false
        try { await doSync() } catch (err) {
          logger.error('[CopyEngine] Falha ao sincronizar mestres', { err: (err as Error).message })
        }
      } while (syncAgain)
    })().finally(() => { syncing = null })
    return syncing
  },

  stopAll(): void {
    for (const { listener } of listeners.values()) listener.stop()
    listeners.clear()
  },

  /** Uma entrada por conta Deriv escutada (cada uma pode ter vários perfis). */
  status(): Array<{ accountId: string; masterIds: string[] }> {
    return [...listeners.entries()].map(([accountId, { listener }]) => ({
      accountId, masterIds: listener.masters.map((m) => m.id),
    }))
  },
}
