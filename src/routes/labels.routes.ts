import { Router, Request, Response } from 'express';
import { redisGet, redisSet } from '@utils/redis.js';
import logger from '@utils/logger.js';
import { requireLocalAuth, requireAdmin } from '@middleware/auth-local.middleware.js';

const router: Router = Router();
const REDIS_KEY = 'nexora:account_labels';

// Só texto de exibição: não muda qual conta é real ou demo.
const DEFAULT_LABELS = { realLabel: 'Real', demoLabel: 'Demo' };
type AccountLabels = typeof DEFAULT_LABELS;

router.get('/', async (_req: Request, res: Response) => {
  try {
    const stored = await redisGet(REDIS_KEY);
    res.json(stored ? JSON.parse(stored) : DEFAULT_LABELS);
  } catch (error) {
    logger.error('Failed to read account labels', { error });
    res.json(DEFAULT_LABELS);
  }
});

router.post('/', requireLocalAuth, requireAdmin, async (req: Request, res: Response) => {
  const { realLabel, demoLabel } = req.body as Partial<AccountLabels>;
  const invalid = (v: unknown) => v !== undefined && (typeof v !== 'string' || !v.trim());

  if (invalid(realLabel) || invalid(demoLabel)) {
    res.status(400).json({ error: 'Rótulos devem ser texto não vazio.' });
    return;
  }

  try {
    const stored = await redisGet(REDIS_KEY);
    const current: AccountLabels = stored ? JSON.parse(stored) : DEFAULT_LABELS;
    const updated: AccountLabels = {
      realLabel: realLabel?.trim() || current.realLabel,
      demoLabel: demoLabel?.trim() || current.demoLabel,
    };
    await redisSet(REDIS_KEY, JSON.stringify(updated));
    logger.info('Account labels updated', { updated });
    res.json(updated);
  } catch (error) {
    logger.error('Failed to update account labels', { error });
    res.status(500).json({ error: 'Falha ao guardar rótulos.' });
  }
});

export default router;
