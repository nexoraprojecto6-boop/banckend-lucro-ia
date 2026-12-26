// ============================================================
// NEXORA — Copy Trader (utilizador)  →  /api/copy
//
// Todas as rotas exigem o login local (x-local-authorization).
// Ordem obrigatória no frontend:
//   1) GET  /status        → se hasPat=false, pedir o PAT
//   2) POST /pat           → { token, accountId? }
//   3) GET  /masters       → lista (403 PAT_REQUIRED sem PAT)
//   4) POST /follow        → { masterId, stake? }   e esperar
//   5) GET  /history       → cópias feitas
// ============================================================

import { Router, Request, Response, NextFunction } from 'express'
import { z } from 'zod'
import { requireLocalAuth } from '@middleware/auth-local.middleware.js'
import {
  CopyService, PatRequiredError, AccountChoiceRequiredError,
} from '@services/copy.service.js'
import { CopyEngine } from '@services/copy-engine.service.js'
import { buildCopyPanel, clearPanelCache } from '@services/copy-panel.service.js'

const router: Router = Router()

const PatSchema = z.object({
  token: z.string().trim().min(8, 'PAT inválido').max(512, 'PAT inválido'),
  accountId: z.string().trim().min(1).max(64).optional(),
})

const AccountSchema = z.object({
  accountId: z.string().trim().min(1).max(64),
})

const FollowSchema = z.object({
  masterId: z.string().uuid('Trader inválido'),
  // Sem stake → copia o mesmo valor do trader mestre.
  stake: z.number().positive('Valor tem de ser positivo').max(100_000).nullable().optional(),
})

// Respostas com código para o frontend reagir (pedir PAT / escolher conta).
function handleCopyError(err: unknown, res: Response, next: NextFunction) {
  if (err instanceof PatRequiredError) {
    return res.status(403).json({ success: false, code: err.code, error: { message: err.message } })
  }
  if (err instanceof AccountChoiceRequiredError) {
    return res.status(400).json({ success: false, code: err.code, accounts: err.accounts, error: { message: err.message } })
  }
  return next(err)
}

// Bloqueia tudo o que vem a seguir sem PAT válido.
async function requirePat(req: Request, res: Response, next: NextFunction) {
  try {
    await CopyService.requirePat(req.localUser!.sub)
    next()
  } catch (err) {
    handleCopyError(err, res, next)
  }
}

router.use(requireLocalAuth)

// ── GET /api/copy/panel ───────────────────────────────────────
// Painel completo do utilizador (ver copy-panel.service.ts). Funciona sem
// PAT: nesse caso devolve step "pat_required" e só a ação de enviar o PAT.
router.get('/panel', async (req: Request, res: Response, next: NextFunction) => {
  try {
    res.json(await buildCopyPanel(req.localUser!.sub))
  } catch (err) {
    next(err)
  }
})

// ── GET /api/copy/status ──────────────────────────────────────
router.get('/status', async (req: Request, res: Response, next: NextFunction) => {
  try {
    const userId = req.localUser!.sub
    const [pat, follow, master] = await Promise.all([
      CopyService.getPatInfo(userId),
      CopyService.getFollow(userId),
      CopyService.findMasterByUser(userId),
    ])
    const followingMaster = follow ? await CopyService.getMaster(follow.masterId) : null
    res.json({
      success: true,
      hasPat: !!pat && pat.status === 'valid',
      pat,                                     // nunca inclui o token
      following: follow && followingMaster ? {
        ...follow,
        master: { id: followingMaster.id, displayName: followingMaster.displayName, active: followingMaster.active, status: followingMaster.status },
      } : null,
      isMaster: !!master,
    })
  } catch (err) {
    next(err)
  }
})

// ── POST /api/copy/pat ────────────────────────────────────────
// Valida o PAT na Deriv e guarda-o cifrado. Se o PAT tiver várias contas
// e não vier accountId → 400 { code: 'ACCOUNT_REQUIRED', accounts: [...] }.
router.post('/pat', async (req: Request, res: Response, next: NextFunction) => {
  try {
    const { token, accountId } = PatSchema.parse(req.body)
    const pat = await CopyService.savePat(req.localUser!.sub, token, accountId)
    void CopyEngine.sync()                     // se for mestre, religa com o PAT novo
    res.json({ success: true, pat })
  } catch (err) {
    handleCopyError(err, res, next)
  }
})

// ── POST /api/copy/account ────────────────────────────────────
// Trader mestre troca a conta de operação com o PAT já guardado.
// Os seguidores mantêm-se e passam a copiar a conta nova.
router.post('/account', requirePat, async (req: Request, res: Response, next: NextFunction) => {
  try {
    const userId = req.localUser!.sub
    const { accountId } = AccountSchema.parse(req.body)
    if (!(await CopyService.findMasterByUser(userId))) {
      return res.status(403).json({ success: false, error: { message: 'Só o trader mestre pode trocar a conta de operação.' } })
    }
    const pat = await CopyService.switchAccount(userId, accountId)
    clearPanelCache(userId)
    void CopyEngine.sync()                     // pára a escuta da conta antiga e liga a nova
    res.json({ success: true, pat })
  } catch (err) {
    handleCopyError(err, res, next)
  }
})

// ── DELETE /api/copy/pat ──────────────────────────────────────
router.delete('/pat', async (req: Request, res: Response, next: NextFunction) => {
  try {
    const userId = req.localUser!.sub
    await CopyService.deletePat(userId)
    if (await CopyService.findMasterByUser(userId)) void CopyEngine.sync()
    res.json({ success: true })
  } catch (err) {
    next(err)
  }
})

// ── GET /api/copy/masters ─────────────────────────────────────
// Todos os mestres ativos. O tipo de conta do mestre (demo/real) não limita:
// cada seguidor copia na sua própria conta.
router.get('/masters', requirePat, async (req: Request, res: Response, next: NextFunction) => {
  try {
    const userId = req.localUser!.sub
    const masters = (await CopyService.listMasters())
      .filter((m) => m.active && m.status === 'ok' && m.userId !== userId)

    const list = await Promise.all(masters.map(async (m) => {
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
    }))
    res.json({ success: true, masters: list })
  } catch (err) {
    next(err)
  }
})

// ── POST /api/copy/follow ─────────────────────────────────────
router.post('/follow', requirePat, async (req: Request, res: Response, next: NextFunction) => {
  try {
    const { masterId, stake } = FollowSchema.parse(req.body)
    const follow = await CopyService.follow(req.localUser!.sub, masterId, stake ?? null)
    res.json({ success: true, follow })
  } catch (err) {
    handleCopyError(err, res, next)
  }
})

// ── POST /api/copy/unfollow ───────────────────────────────────
router.post('/unfollow', async (req: Request, res: Response, next: NextFunction) => {
  try {
    await CopyService.unfollow(req.localUser!.sub)
    res.json({ success: true })
  } catch (err) {
    next(err)
  }
})

// ── GET /api/copy/history?limit=50 ────────────────────────────
router.get('/history', requirePat, async (req: Request, res: Response, next: NextFunction) => {
  try {
    const limit = Number(req.query.limit) || 50
    const history = await CopyService.getHistory(req.localUser!.sub, limit)
    res.json({ success: true, history })
  } catch (err) {
    next(err)
  }
})

export default router
