// ============================================================
// NEXORA — Copy Trader (admin)  →  /api/admin/copy
//
// Só admins (login local + role admin).
//   GET    /candidates        utilizadores com PAT válido que podem ser mestres
//   GET    /masters           todos os mestres (ativos e inativos) + estatísticas
//   POST   /masters           { userId, displayName?, position?, confidence?, profitTotal? }
//   PATCH  /masters/:id       { displayName?, position?, confidence?, profitTotal?, active? }
//   DELETE /masters/:id       remove o mestre e os seus seguidores
//   GET    /engine            mestres a serem escutados neste momento
// ============================================================

import { Router, Request, Response, NextFunction } from 'express'
import { z } from 'zod'
import { requireLocalAuth, requireAdmin } from '@middleware/auth-local.middleware.js'
import { CopyService } from '@services/copy.service.js'
import { CopyEngine } from '@services/copy-engine.service.js'
import { clearPanelCache } from '@services/copy-panel.service.js'

const router: Router = Router()
router.use(requireLocalAuth, requireAdmin)

const confidence  = z.number().min(0).max(100).nullable()
const profitTotal = z.number().min(-1_000_000_000).max(1_000_000_000).nullable()
const position    = z.number().int().min(1).max(10_000)

const CreateMasterSchema = z.object({
  userId: z.string().uuid('userId inválido'),
  displayName: z.string().trim().max(60).optional(),
  position: position.optional(),
  confidence: confidence.optional(),
  profitTotal: profitTotal.optional(),
})

const UpdateMasterSchema = z.object({
  displayName: z.string().trim().min(1).max(60).optional(),
  position: position.optional(),
  confidence: confidence.optional(),
  profitTotal: profitTotal.optional(),
  active: z.boolean().optional(),
})

router.get('/candidates', async (_req: Request, res: Response, next: NextFunction) => {
  try {
    res.json({ success: true, candidates: await CopyService.listCandidates() })
  } catch (err) {
    next(err)
  }
})

router.get('/masters', async (_req: Request, res: Response, next: NextFunction) => {
  try {
    const masters = await CopyService.listMasters()
    const list = await Promise.all(masters.map(async (m) => ({ ...m, ...(await CopyService.getMasterStats(m.id)) })))
    res.json({ success: true, masters: list })
  } catch (err) {
    next(err)
  }
})

router.post('/masters', async (req: Request, res: Response, next: NextFunction) => {
  try {
    const input = CreateMasterSchema.parse(req.body)
    const master = await CopyService.createMaster({ ...input, userId: input.userId as string })
    await CopyEngine.sync()
    res.status(201).json({ success: true, master })
  } catch (err) {
    next(err)
  }
})

router.patch('/masters/:id', async (req: Request, res: Response, next: NextFunction) => {
  try {
    const patch = UpdateMasterSchema.parse(req.body)
    const master = await CopyService.updateMaster(req.params.id, patch)
    await CopyEngine.sync()
    res.json({ success: true, master })
  } catch (err) {
    next(err)
  }
})

router.delete('/masters/:id', async (req: Request, res: Response, next: NextFunction) => {
  try {
    await CopyService.deleteMaster(req.params.id)
    await CopyEngine.sync()
    res.json({ success: true })
  } catch (err) {
    next(err)
  }
})

router.get('/demo-accounts', async (_req: Request, res: Response, next: NextFunction) => {
  try {
    res.json({ success: true, accounts: await CopyService.listDemoAccounts() })
  } catch (err) {
    next(err)
  }
})

router.delete('/demo-accounts/:userId', async (req: Request, res: Response, next: NextFunction) => {
  try {
    await CopyService.removeDemoAccount(req.params.userId)
    clearPanelCache(req.params.userId)
    res.json({ success: true })
  } catch (err) {
    next(err)
  }
})

router.get('/engine', (_req: Request, res: Response) => {
  res.json({ success: true, listening: CopyEngine.status() })
})

export default router
