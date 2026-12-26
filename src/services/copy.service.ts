// ============================================================
// NEXORA — Copy Trader: dados + chamadas REST à Deriv
//
// Fluxo:
//   1) Utilizador envia o PAT (obrigatório antes de tudo). O backend valida
//      o PAT na Deriv (GET /trading/v1/options/accounts exige scope `trade`),
//      liga-o a UMA conta e guarda-o cifrado (AES-256-GCM).
//   2) Admin escolhe, entre utilizadores com PAT válido, quem é trader mestre,
//      e define posição, confiança (0-100) e lucro somado. O mesmo utilizador
//      (mesma conta) pode ser promovido várias vezes, cada uma com nome e
//      posição próprios (perfis diferentes).
//   3) Utilizador vê a lista, escolhe um e espera — o motor
//      (copy-engine.service.ts) replica cada compra do mestre, na conta do
//      próprio seguidor (demo ou real), via bulk-purchase. O tipo de conta
//      do mestre não limita quem o pode seguir.
//
// Chaves Redis (com fallback em memória, como o user.service.ts):
//   copy:pat:{userId}              -> JSON StoredPat (token cifrado)
//   copy:pat:account:{accountId}   -> userId   (uma conta Deriv = um utilizador)
//   copy:pats                      -> SET userIds com PAT
//   copy:master:{masterId}         -> JSON CopyMaster
//   copy:masters                   -> SET masterIds
//   copy:master:stats:{masterId}   -> HASH { copiedTrades, lastTradeAt }
//   copy:follow:{userId}           -> JSON FollowInfo
//   copy:followers:{masterId}      -> SET userIds
//   copy:history:{userId}          -> LIST (últimos 100 eventos)
// ============================================================

import crypto from 'crypto'
import axios from 'axios'
import { v4 as uuidv4 } from 'uuid'
import { getRedisClient, isRedisConnected } from '@utils/redis.js'
import logger from '@utils/logger.js'
import { config } from '@config/index.js'
import { UserService } from '@services/user.service.js'
import { AppError, ConflictError, NotFoundError } from '../types/errors.js'

// ─── Tipos ────────────────────────────────────────────────────

export type AccountType = 'demo' | 'real'

export interface DerivAccount {
  account_id: string
  balance: number
  currency: string
  group: string
  status: 'active' | 'inactive'
  account_type: AccountType
}

interface StoredPat {
  userId: string
  accountId: string
  accountType: AccountType
  currency: string
  last4: string
  enc: string
  iv: string
  tag: string
  status: 'valid' | 'invalid'
  createdAt: number
  updatedAt: number
}

export type PatInfo = Omit<StoredPat, 'enc' | 'iv' | 'tag'>

export interface CopyMaster {
  id: string
  userId: string
  email: string
  accountId: string
  accountType: AccountType
  currency: string
  displayName: string
  position: number
  confidence: number | null     // 0..100, definido pelo admin
  profitTotal: number | null    // lucro somado, definido pelo admin
  active: boolean
  status: 'ok' | 'pat_invalid'
  createdAt: number
  updatedAt: number
}

export interface FollowInfo {
  userId: string
  masterId: string
  stake: number | null          // null = copia o valor do mestre
  since: number
}

export interface CopyHistoryEntry {
  at: number
  masterId: string
  masterContractId: number
  contractType: string
  symbol: string
  stake: number
  ok: boolean
  contractId?: number
  error?: string
}

/** Seguidor pronto para o motor (token já decifrado, só em memória). */
export interface FollowerTarget {
  userId: string
  masterId: string              // perfil de mestre que este utilizador segue
  accountId: string
  accountType: AccountType
  currency: string
  token: string
  stake: number | null
}

/** O utilizador ainda não enviou PAT válido → 403 PAT_REQUIRED. */
export class PatRequiredError extends AppError {
  public code = 'PAT_REQUIRED'
  constructor(message = 'Envia o teu PAT (Personal Access Token) da Deriv antes de continuar.') {
    super(message, 403)
  }
}

/** O PAT tem várias contas e não foi indicada qual usar. */
export class AccountChoiceRequiredError extends AppError {
  public code = 'ACCOUNT_REQUIRED'
  constructor(public accounts: Array<Pick<DerivAccount, 'account_id' | 'account_type' | 'currency'>>) {
    super('Este PAT tem várias contas. Escolhe qual usar (accountId).', 400)
  }
}

// ─── Cifra do PAT (AES-256-GCM) ───────────────────────────────
// Define COPY_PAT_SECRET no Render. Se mudar, os PATs guardados deixam de
// abrir e os utilizadores têm de os enviar de novo.

const RAW_SECRET = (process.env.COPY_PAT_SECRET ?? '').trim()
if (!RAW_SECRET) {
  logger.warn('[Copy] COPY_PAT_SECRET não definido — a derivar a chave do JWT_SECRET. Define-o em produção.')
}
const KEY = crypto.createHash('sha256').update(RAW_SECRET || `${config.security.jwtSecret}:copy-pat`).digest()

function encrypt(plain: string): { enc: string; iv: string; tag: string } {
  const iv = crypto.randomBytes(12)
  const cipher = crypto.createCipheriv('aes-256-gcm', KEY, iv)
  const enc = Buffer.concat([cipher.update(plain, 'utf8'), cipher.final()])
  return { enc: enc.toString('base64'), iv: iv.toString('base64'), tag: cipher.getAuthTag().toString('base64') }
}

function decrypt(p: { enc: string; iv: string; tag: string }): string {
  const decipher = crypto.createDecipheriv('aes-256-gcm', KEY, Buffer.from(p.iv, 'base64'))
  decipher.setAuthTag(Buffer.from(p.tag, 'base64'))
  return Buffer.concat([decipher.update(Buffer.from(p.enc, 'base64')), decipher.final()]).toString('utf8')
}

// ─── Armazenamento (Redis + fallback em memória) ──────────────

const mem = {
  kv: new Map<string, string>(),
  sets: new Map<string, Set<string>>(),
  lists: new Map<string, string[]>(),
  hashes: new Map<string, Map<string, string>>(),
}

function warn(op: string, err: unknown) {
  logger.warn(`[Copy] Falha no Redis (${op}), a usar memória`, { err })
}

async function kvGet(key: string): Promise<string | null> {
  if (isRedisConnected()) {
    try { return await getRedisClient().get(key) } catch (err) { warn('get', err) }
  }
  return mem.kv.get(key) ?? null
}

async function kvSet(key: string, value: string): Promise<void> {
  if (isRedisConnected()) {
    try { await getRedisClient().set(key, value); return } catch (err) { warn('set', err) }
  }
  mem.kv.set(key, value)
}

async function kvDel(key: string): Promise<void> {
  if (isRedisConnected()) {
    try { await getRedisClient().del(key); return } catch (err) { warn('del', err) }
  }
  mem.kv.delete(key)
}

async function setAdd(key: string, member: string): Promise<void> {
  if (isRedisConnected()) {
    try { await getRedisClient().sAdd(key, member); return } catch (err) { warn('sAdd', err) }
  }
  if (!mem.sets.has(key)) mem.sets.set(key, new Set())
  mem.sets.get(key)!.add(member)
}

async function setRem(key: string, member: string): Promise<void> {
  if (isRedisConnected()) {
    try { await getRedisClient().sRem(key, member); return } catch (err) { warn('sRem', err) }
  }
  mem.sets.get(key)?.delete(member)
}

async function setMembers(key: string): Promise<string[]> {
  if (isRedisConnected()) {
    try { return await getRedisClient().sMembers(key) } catch (err) { warn('sMembers', err) }
  }
  return Array.from(mem.sets.get(key) ?? [])
}

async function listPush(key: string, value: string, max: number): Promise<void> {
  if (isRedisConnected()) {
    try {
      await getRedisClient().multi().lPush(key, value).lTrim(key, 0, max - 1).exec()
      return
    } catch (err) { warn('lPush', err) }
  }
  const list = mem.lists.get(key) ?? []
  list.unshift(value)
  mem.lists.set(key, list.slice(0, max))
}

async function listRange(key: string, count: number): Promise<string[]> {
  if (isRedisConnected()) {
    try { return await getRedisClient().lRange(key, 0, count - 1) } catch (err) { warn('lRange', err) }
  }
  return (mem.lists.get(key) ?? []).slice(0, count)
}

async function hashIncr(key: string, field: string, by: number): Promise<void> {
  if (isRedisConnected()) {
    try { await getRedisClient().hIncrBy(key, field, by); return } catch (err) { warn('hIncrBy', err) }
  }
  const h = mem.hashes.get(key) ?? new Map<string, string>()
  h.set(field, String(Number(h.get(field) ?? 0) + by))
  mem.hashes.set(key, h)
}

async function hashSet(key: string, field: string, value: string): Promise<void> {
  if (isRedisConnected()) {
    try { await getRedisClient().hSet(key, field, value); return } catch (err) { warn('hSet', err) }
  }
  const h = mem.hashes.get(key) ?? new Map<string, string>()
  h.set(field, value)
  mem.hashes.set(key, h)
}

async function hashGetAll(key: string): Promise<Record<string, string>> {
  if (isRedisConnected()) {
    try { return await getRedisClient().hGetAll(key) } catch (err) { warn('hGetAll', err) }
  }
  return Object.fromEntries(mem.hashes.get(key) ?? new Map<string, string>())
}

const K = {
  pat: (userId: string) => `copy:pat:${userId}`,
  patAccount: (accountId: string) => `copy:pat:account:${accountId}`,
  pats: 'copy:pats',
  master: (id: string) => `copy:master:${id}`,
  masters: 'copy:masters',
  masterStats: (id: string) => `copy:master:stats:${id}`,
  follow: (userId: string) => `copy:follow:${userId}`,
  followers: (masterId: string) => `copy:followers:${masterId}`,
  history: (userId: string) => `copy:history:${userId}`,
}

const HISTORY_MAX = 100

function parse<T>(raw: string | null): T | null {
  if (!raw) return null
  try { return JSON.parse(raw) as T } catch { return null }
}

function toPatInfo(p: StoredPat): PatInfo {
  const { enc, iv, tag, ...info } = p
  return info
}

// ─── REST Deriv (PAT) ─────────────────────────────────────────

const http = axios.create({
  baseURL: config.deriv.apiBaseUrl,
  timeout: 15_000,
  validateStatus: () => true,
})

function patHeaders(token: string) {
  return { Authorization: `Bearer ${token}`, 'Deriv-App-ID': config.deriv.appId }
}

function derivErrorMessage(data: unknown, fallback: string): string {
  const d = data as { errors?: Array<{ message?: string }>; error?: { message?: string }; message?: string } | null
  return d?.errors?.[0]?.message ?? d?.error?.message ?? d?.message ?? fallback
}

export class DerivPatError extends AppError {
  constructor(message: string, statusCode: number) {
    super(message, statusCode)
  }
}

export const DerivPat = {
  /** Valida o PAT e devolve as contas. GET accounts exige scope `trade`. */
  async getAccounts(token: string): Promise<DerivAccount[]> {
    const res = await http.get('/trading/v1/options/accounts', { headers: patHeaders(token) })
    if (res.status === 401 || res.status === 403) {
      throw new DerivPatError('PAT inválido, expirado ou sem o scope "trade".', 400)
    }
    if (res.status >= 400) {
      throw new DerivPatError(derivErrorMessage(res.data, 'Falha ao validar o PAT na Deriv.'), 502)
    }
    return (res.data?.data ?? []) as DerivAccount[]
  },

  /** URL WebSocket com OTP para a conta do PAT. */
  async getOtpUrl(accountId: string, token: string): Promise<string> {
    const res = await http.post(
      `/trading/v1/options/accounts/${encodeURIComponent(accountId)}/otp`,
      {},
      { headers: { ...patHeaders(token), 'Content-Type': 'application/json' } },
    )
    if (res.status === 401 || res.status === 403) {
      throw new DerivPatError('PAT do trader mestre inválido ou revogado.', 401)
    }
    const url = res.data?.data?.url as string | undefined
    if (res.status >= 400 || !url) {
      throw new DerivPatError(derivErrorMessage(res.data, 'Falha ao obter OTP.'), res.status === 429 ? 429 : 502)
    }
    return url
  },

  /** Compra o mesmo contrato em até 100 contas (só Deriv-App-ID + PATs, nunca Bearer). */
  async bulkPurchase(
    accountType: AccountType,
    contractParameters: Record<string, unknown>,
    accounts: Array<{ account_id: string; token: string }>,
  ): Promise<{ status: number; transactions: Array<Record<string, unknown>>; error?: string }> {
    const res = await http.post(
      `/trading/v1/options/contracts/bulk-purchase/${accountType}`,
      { contract_parameters: contractParameters, accounts },
      { headers: { 'Deriv-App-ID': config.deriv.appId, 'Content-Type': 'application/json' } },
    )
    const transactions = (res.data?.data?.transactions ?? []) as Array<Record<string, unknown>>
    return {
      status: res.status,
      transactions,
      error: res.status >= 400 ? derivErrorMessage(res.data, `HTTP ${res.status}`) : undefined,
    }
  },
}

// ─── Serviço ──────────────────────────────────────────────────

export class CopyService {

  // ── PAT ──────────────────────────────────────────────────────

  static async savePat(userId: string, token: string, accountId?: string): Promise<PatInfo> {
    const accounts = (await DerivPat.getAccounts(token)).filter((a) => a.status === 'active')
    if (accounts.length === 0) throw new DerivPatError('Nenhuma conta ativa associada a este PAT.', 400)

    let account: DerivAccount | undefined
    if (accountId) {
      account = accounts.find((a) => a.account_id === accountId)
      if (!account) throw new DerivPatError('Esta conta não pertence ao PAT enviado.', 400)
    } else if (accounts.length === 1) {
      account = accounts[0]
    } else {
      throw new AccountChoiceRequiredError(
        accounts.map((a) => ({ account_id: a.account_id, account_type: a.account_type, currency: a.currency })),
      )
    }

    // Uma conta Deriv só pode estar ligada a um utilizador da plataforma.
    const owner = await kvGet(K.patAccount(account.account_id))
    if (owner && owner !== userId) throw new ConflictError('Esta conta Deriv já está ligada a outro utilizador.')

    const previous = parse<StoredPat>(await kvGet(K.pat(userId)))
    if (previous && previous.accountId !== account.account_id) {
      // Trocou de conta: deixa de seguir (o tipo de conta pode ter mudado).
      await this.unfollow(userId)
      await kvDel(K.patAccount(previous.accountId))
    }

    const now = Date.now()
    const stored: StoredPat = {
      userId,
      accountId: account.account_id,
      accountType: account.account_type,
      currency: account.currency,
      last4: token.slice(-4),
      ...encrypt(token),
      status: 'valid',
      createdAt: previous?.createdAt ?? now,
      updatedAt: now,
    }
    await kvSet(K.pat(userId), JSON.stringify(stored))
    await kvSet(K.patAccount(account.account_id), userId)
    await setAdd(K.pats, userId)

    // Se este utilizador tem perfis de mestre, atualiza a conta de TODOS e reativa-os.
    for (const master of await this.findMastersByUser(userId)) {
      master.accountId = stored.accountId
      master.accountType = stored.accountType
      master.currency = stored.currency
      master.status = 'ok'
      master.updatedAt = now
      await kvSet(K.master(master.id), JSON.stringify(master))
    }

    logger.info('[Copy] PAT guardado', { userId, accountId: stored.accountId, accountType: stored.accountType })
    return toPatInfo(stored)
  }

  /**
   * Troca a conta de operação usando o PAT já guardado (sem pedir o PAT de novo).
   * Os seguidores ficam ligados ao perfil de mestre (copy:followers:{masterId}),
   * por isso continuam a seguir e passam a copiar a conta nova.
   */
  static async switchAccount(userId: string, accountId: string): Promise<PatInfo> {
    const stored = parse<StoredPat>(await kvGet(K.pat(userId)))
    if (!stored || stored.status !== 'valid') throw new PatRequiredError()
    if (stored.accountId === accountId) return toPatInfo(stored)

    const { token } = await this.requirePat(userId)
    const accounts = await DerivPat.getAccounts(token).catch(async (err) => {
      if (err instanceof DerivPatError && err.statusCode === 400) await this.markPatInvalid(userId)
      throw err
    })
    const account = accounts.find((a) => a.account_id === accountId && a.status === 'active')
    if (!account) throw new DerivPatError('Esta conta não pertence ao teu PAT ou não está ativa.', 400)

    const owner = await kvGet(K.patAccount(account.account_id))
    if (owner && owner !== userId) throw new ConflictError('Esta conta Deriv já está ligada a outro utilizador.')

    const now = Date.now()
    await kvDel(K.patAccount(stored.accountId))
    stored.accountId = account.account_id
    stored.accountType = account.account_type
    stored.currency = account.currency
    stored.updatedAt = now
    await kvSet(K.pat(userId), JSON.stringify(stored))
    await kvSet(K.patAccount(account.account_id), userId)

    // Perfis de mestre passam para a conta nova; os seguidores não são tocados.
    for (const master of await this.findMastersByUser(userId)) {
      master.accountId = stored.accountId
      master.accountType = stored.accountType
      master.currency = stored.currency
      master.status = 'ok'
      master.updatedAt = now
      await kvSet(K.master(master.id), JSON.stringify(master))
    }

    logger.info('[Copy] Conta trocada', { userId, accountId: stored.accountId, accountType: stored.accountType })
    return toPatInfo(stored)
  }

  static async getPatInfo(userId: string): Promise<PatInfo | null> {
    const p = parse<StoredPat>(await kvGet(K.pat(userId)))
    return p ? toPatInfo(p) : null
  }

  /** PAT válido + token decifrado. Lança PatRequiredError se não houver. */
  static async requirePat(userId: string): Promise<PatInfo & { token: string }> {
    const p = parse<StoredPat>(await kvGet(K.pat(userId)))
    if (!p || p.status !== 'valid') throw new PatRequiredError()
    try {
      return { ...toPatInfo(p), token: decrypt(p) }
    } catch {
      throw new PatRequiredError('O PAT guardado já não pode ser lido. Envia-o de novo.')
    }
  }

  static async markPatInvalid(userId: string): Promise<void> {
    const p = parse<StoredPat>(await kvGet(K.pat(userId)))
    if (!p || p.status === 'invalid') return
    p.status = 'invalid'
    p.updatedAt = Date.now()
    await kvSet(K.pat(userId), JSON.stringify(p))
    await this.unfollow(userId)
    logger.warn('[Copy] PAT marcado como inválido', { userId })
  }

  static async deletePat(userId: string): Promise<void> {
    const p = parse<StoredPat>(await kvGet(K.pat(userId)))
    await this.unfollow(userId)
    if (p) await kvDel(K.patAccount(p.accountId))
    await kvDel(K.pat(userId))
    await setRem(K.pats, userId)
  }

  // ── Mestres ──────────────────────────────────────────────────

  static async getMaster(id: string): Promise<CopyMaster | null> {
    return parse<CopyMaster>(await kvGet(K.master(id)))
  }

  static async listMasters(): Promise<CopyMaster[]> {
    const ids = await setMembers(K.masters)
    const list = (await Promise.all(ids.map((id) => this.getMaster(id)))).filter((m): m is CopyMaster => !!m)
    return list.sort((a, b) => a.position - b.position || (b.profitTotal ?? 0) - (a.profitTotal ?? 0))
  }

  /** Primeiro perfil de mestre do utilizador (serve para saber se é mestre). */
  static async findMasterByUser(userId: string): Promise<CopyMaster | null> {
    return (await this.listMasters()).find((m) => m.userId === userId) ?? null
  }

  /** Todos os perfis de mestre da mesma conta/utilizador. */
  static async findMastersByUser(userId: string): Promise<CopyMaster[]> {
    return (await this.listMasters()).filter((m) => m.userId === userId)
  }

  static async getMasterStats(id: string): Promise<{ copiedTrades: number; lastTradeAt: number | null; followers: number }> {
    const [h, followers] = await Promise.all([hashGetAll(K.masterStats(id)), setMembers(K.followers(id))])
    return {
      copiedTrades: Number(h.copiedTrades ?? 0),
      lastTradeAt: h.lastTradeAt ? Number(h.lastTradeAt) : null,
      followers: followers.length,
    }
  }

  static async recordMasterTrade(id: string): Promise<void> {
    await hashIncr(K.masterStats(id), 'copiedTrades', 1)
    await hashSet(K.masterStats(id), 'lastTradeAt', String(Date.now()))
  }

  /**
   * Utilizadores com PAT válido que o admin pode promover. Quem já é mestre
   * continua na lista (pode ser promovido outra vez com outro nome/posição);
   * `promotions` diz quantos perfis já tem.
   */
  static async listCandidates(): Promise<Array<{ userId: string; email: string; fullName: string; promotions: number } & PatInfo>> {
    const [userIds, masters] = await Promise.all([setMembers(K.pats), this.listMasters()])
    const promotions = new Map<string, number>()
    for (const m of masters) promotions.set(m.userId, (promotions.get(m.userId) ?? 0) + 1)

    const out: Array<{ userId: string; email: string; fullName: string; promotions: number } & PatInfo> = []
    for (const userId of userIds) {
      const [pat, user] = await Promise.all([this.getPatInfo(userId), UserService.findById(userId)])
      if (!pat || pat.status !== 'valid' || !user || user.status === 'blocked') continue
      out.push({ ...pat, userId, email: user.email, fullName: user.fullName, promotions: promotions.get(userId) ?? 0 })
    }
    return out
  }

  /** Utilizadores (não mestres) com PAT de conta demo, para o admin remover. */
  static async listDemoAccounts(): Promise<Array<{ userId: string; email: string; fullName: string; accountId: string }>> {
    const [userIds, masters] = await Promise.all([setMembers(K.pats), this.listMasters()])
    const masterIds = new Set(masters.map((m) => m.userId))
    const out: Array<{ userId: string; email: string; fullName: string; accountId: string }> = []
    for (const userId of userIds) {
      if (masterIds.has(userId)) continue
      const pat = await this.getPatInfo(userId)
      if (!pat || pat.accountType !== 'demo') continue
      const user = await UserService.findById(userId)
      out.push({ userId, email: user?.email ?? '', fullName: user?.fullName ?? '', accountId: pat.accountId })
    }
    return out
  }

  /** Apaga o PAT só se for mesmo demo e não for mestre. */
  static async removeDemoAccount(userId: string): Promise<void> {
    const pat = await this.getPatInfo(userId)
    if (!pat || pat.accountType !== 'demo' || (await this.findMasterByUser(userId))) {
      throw new ConflictError('Este utilizador não tem uma conta demo removível.')
    }
    await this.deletePat(userId)
  }

  /** Admin promove um utilizador a mestre. O backend valida tudo aqui. */
  static async createMaster(input: {
    userId: string
    displayName?: string
    position?: number
    confidence?: number | null
    profitTotal?: number | null
  }): Promise<CopyMaster> {
    const user = await UserService.findById(input.userId)
    if (!user) throw new NotFoundError('Utilizador não encontrado')
    if (user.status === 'blocked') throw new ConflictError('Utilizador bloqueado não pode ser trader mestre')

    // PAT obrigatório e revalidado agora na Deriv.
    let pat: PatInfo & { token: string }
    try {
      pat = await this.requirePat(user.id)
    } catch {
      throw new ConflictError('Este utilizador ainda não enviou um PAT válido')
    }
    const accounts = await DerivPat.getAccounts(pat.token).catch(async (err) => {
      await this.markPatInvalid(user.id)
      throw err
    })
    const acc = accounts.find((a) => a.account_id === pat.accountId)
    if (!acc || acc.status !== 'active') throw new ConflictError('A conta Deriv deste utilizador não está ativa')

    // Um mestre não segue ninguém.
    await this.unfollow(user.id)

    const now = Date.now()
    const masters = await this.listMasters()
    const master: CopyMaster = {
      id: uuidv4(),
      userId: user.id,
      email: user.email,
      accountId: pat.accountId,
      accountType: pat.accountType,
      currency: pat.currency,
      displayName: input.displayName?.trim() || user.fullName,
      position: input.position ?? masters.length + 1,
      confidence: input.confidence ?? null,
      profitTotal: input.profitTotal ?? null,
      active: true,
      status: 'ok',
      createdAt: now,
      updatedAt: now,
    }
    await kvSet(K.master(master.id), JSON.stringify(master))
    await setAdd(K.masters, master.id)
    logger.info('[Copy] Trader mestre criado', { masterId: master.id, userId: user.id })
    return master
  }

  static async updateMaster(
    id: string,
    patch: Partial<Pick<CopyMaster, 'displayName' | 'position' | 'confidence' | 'profitTotal' | 'active'>>,
  ): Promise<CopyMaster> {
    const master = await this.getMaster(id)
    if (!master) throw new NotFoundError('Trader mestre não encontrado')
    if (patch.displayName !== undefined) master.displayName = patch.displayName.trim() || master.displayName
    if (patch.position !== undefined) master.position = patch.position
    if (patch.confidence !== undefined) master.confidence = patch.confidence
    if (patch.profitTotal !== undefined) master.profitTotal = patch.profitTotal
    if (patch.active !== undefined) master.active = patch.active
    master.updatedAt = Date.now()
    await kvSet(K.master(id), JSON.stringify(master))
    return master
  }

  static async setMasterStatus(id: string, status: CopyMaster['status']): Promise<void> {
    const master = await this.getMaster(id)
    if (!master || master.status === status) return
    master.status = status
    master.updatedAt = Date.now()
    await kvSet(K.master(id), JSON.stringify(master))
  }

  static async deleteMaster(id: string): Promise<void> {
    const master = await this.getMaster(id)
    if (!master) throw new NotFoundError('Trader mestre não encontrado')
    for (const userId of await setMembers(K.followers(id))) {
      await kvDel(K.follow(userId))
    }
    await kvDel(K.followers(id))
    await kvDel(K.masterStats(id))
    await kvDel(K.master(id))
    await setRem(K.masters, id)
    logger.info('[Copy] Trader mestre removido', { masterId: id })
  }

  // ── Seguir ───────────────────────────────────────────────────

  static async getFollow(userId: string): Promise<FollowInfo | null> {
    return parse<FollowInfo>(await kvGet(K.follow(userId)))
  }

  static async follow(userId: string, masterId: string, stake: number | null): Promise<FollowInfo> {
    await this.requirePat(userId)
    const master = await this.getMaster(masterId)
    if (!master || !master.active || master.status !== 'ok') throw new NotFoundError('Trader mestre indisponível')
    if (master.userId === userId) throw new ConflictError('Não podes seguir-te a ti próprio')
    if (await this.findMasterByUser(userId)) throw new ConflictError('Um trader mestre não pode seguir outro')

    const current = await this.getFollow(userId)
    if (current && current.masterId !== masterId) await setRem(K.followers(current.masterId), userId)

    const info: FollowInfo = { userId, masterId, stake, since: current?.masterId === masterId ? current.since : Date.now() }
    await kvSet(K.follow(userId), JSON.stringify(info))
    await setAdd(K.followers(masterId), userId)
    logger.info('[Copy] A seguir', { userId, masterId, stake })
    return info
  }

  static async unfollow(userId: string): Promise<void> {
    const current = await this.getFollow(userId)
    if (!current) return
    await setRem(K.followers(current.masterId), userId)
    await kvDel(K.follow(userId))
    logger.info('[Copy] Deixou de seguir', { userId, masterId: current.masterId })
  }

  /**
   * Seguidores prontos para o motor (PAT válido). Cada um copia na sua própria
   * conta (demo ou real), seja qual for a conta em que o mestre opera.
   */
  static async getFollowerTargets(master: CopyMaster): Promise<FollowerTarget[]> {
    const out: FollowerTarget[] = []
    for (const userId of await setMembers(K.followers(master.id))) {
      const follow = await this.getFollow(userId)
      if (!follow || follow.masterId !== master.id) {
        await setRem(K.followers(master.id), userId)
        continue
      }
      try {
        const pat = await this.requirePat(userId)
        out.push({
          userId,
          masterId: master.id,
          accountId: pat.accountId,
          accountType: pat.accountType,
          currency: pat.currency,
          token: pat.token,
          stake: follow.stake,
        })
      } catch {
        await this.unfollow(userId)
      }
    }
    return out
  }

  // ── Histórico ────────────────────────────────────────────────

  static async addHistory(userId: string, entry: CopyHistoryEntry): Promise<void> {
    await listPush(K.history(userId), JSON.stringify(entry), HISTORY_MAX)
  }

  static async getHistory(userId: string, limit = 50): Promise<CopyHistoryEntry[]> {
    const raws = await listRange(K.history(userId), Math.min(Math.max(limit, 1), HISTORY_MAX))
    return raws.map((r) => parse<CopyHistoryEntry>(r)).filter((e): e is CopyHistoryEntry => !!e)
  }
}
