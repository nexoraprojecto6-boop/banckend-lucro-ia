import { Router, Request, Response } from 'express';
import logger from '@utils/logger.js';
import { requireLocalAuth, requireAdmin } from '@middleware/auth-local.middleware.js';
import { DerivAPIService, DerivTokenExpiredError } from '@services/deriv-api.service.js';
import { config } from '@config/index.js';

const router: Router = Router();

// ─── Lista de admins ──────────────────────────────────────────
// Mesma fonte usada em server.ts (fluxo WebSocket: session.isAdmin).
// Configurada via variável de ambiente:
//   ADMIN_ACCOUNT_IDS=DOT90000001,DOT90000002
// Lida aqui directamente do process.env (não de config/index.ts)
// para evitar duplicar/desincronizar a definição entre os dois
// pontos do código que precisam dela.
const ADMIN_IDS = new Set<string>(
  (process.env.ADMIN_ACCOUNT_IDS ?? '').split(',').map(s => s.trim()).filter(Boolean)
);

/**
 * GET /api/admin/check
 *
 * Verifica se a conta identificada pelo header "x-cr" está na lista
 * de admins. Usado pelo frontend (api.checkAdmin) para decidir se
 * mostra o painel "DASHBOARD ADMIN" no menu.
 *
 * Não exige o accountId via query/body para manter consistência com
 * o que o frontend já envia (header x-cr), evitando duplicar a forma
 * de identificar a conta.
 */
router.get('/check', (req: Request, res: Response) => {
  const accountId = req.headers['x-cr'] as string | undefined;
  if (!accountId) {
    res.status(400).json({ isAdmin: false, error: 'Missing x-cr header' });
    return;
  }
  const isAdmin = ADMIN_IDS.has(accountId);
  logger.info('Admin check', { accountId, isAdmin });
  res.json({ isAdmin });
});

// ─── Relatório de Comissão (markup-statistics) ─────────────────

const MIN_YEAR = 2015;
const MAX_YEAR = 2100;

/**
 * Calcula o intervalo [primeiro dia, último dia] de um mês/ano,
 * em formato "YYYY-MM-DD". Se o mês pedido ainda estiver a decorrer
 * (mês/ano atual), o fim do intervalo é limitado a hoje — a Deriv
 * não tem dados de dias futuros.
 */
function monthRange(year: number, month: number): { from: string; to: string } {
  const fmt = (d: Date) => d.toISOString().slice(0, 10);

  const from = new Date(Date.UTC(year, month - 1, 1));
  const lastDayOfMonth = new Date(Date.UTC(year, month, 0));

  const today = new Date();
  const todayUTC = new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate()));

  const to = lastDayOfMonth > todayUTC ? todayUTC : lastDayOfMonth;

  return { from: fmt(from), to: fmt(to) };
}

// App cujas comissões são mostradas (Nexora IA)
const NEXORA_APP_ID = (process.env.DERIV_APP_ID ?? '').trim();

// Divisão da comissão — a soma tem de ser 100
const COMMISSION_SHARES = [
  { name: 'Kenvin Developer', pct: 35 },
  { name: 'Edson Pacheco', pct: 25 },
  { name: 'Partner', pct: 40 },
];

/**
 * GET /api/admin/markup-statistics
 *
 * Aceita DOIS modos de filtro (mutuamente exclusivos):
 *   - ?month=7&year=2026        → relatório do mês inteiro
 *   - ?date_from=...&date_to=... → intervalo personalizado (YYYY-MM-DD)
 *
 * Relatório de comissão (markup) da app na Deriv. Usa o
 * DERIV_MARKUP_TOKEN (token do dono da app, scope "Informações
 * sobre o aplicativo" / application_read) — nunca o token de sessão
 * de um utilizador comum.
 *
 * A comissão total é dividida 50/50 entre "Kelvin" e "Plataforma"
 * (commission_split na resposta) — percentagem fixa, ajustável aqui
 * se o acordo mudar.
 *
 * Protegida pelo sistema de sessão local (JWT + role 'admin'), já
 * que expõe dados financeiros da operação como um todo.
 */
router.get('/markup-statistics', requireLocalAuth, requireAdmin, async (req: Request, res: Response) => {
  const { month, year, date_from, date_to } = req.query as Record<string, string | undefined>;

  let dateFrom: string | undefined;
  let dateTo: string | undefined;

  if (month && year) {
    const m = parseInt(month, 10);
    const y = parseInt(year, 10);
    if (!Number.isInteger(m) || m < 1 || m > 12 || !Number.isInteger(y) || y < MIN_YEAR || y > MAX_YEAR) {
      res.status(400).json({ error: 'Mês (1-12) ou ano inválidos' });
      return;
    }
    const range = monthRange(y, m);
    dateFrom = range.from;
    dateTo = range.to;
  } else {
    dateFrom = date_from;
    dateTo = date_to;
  }

  if (!dateFrom || !dateTo) {
    res.status(400).json({ error: 'Indica month+year, ou date_from+date_to (formato YYYY-MM-DD)' });
    return;
  }

  if (!config.deriv.markupToken) {
    logger.error('[Admin] DERIV_MARKUP_TOKEN não configurado');
    res.status(500).json({
      error: 'MARKUP_TOKEN_MISSING',
      message: 'Relatório de comissão não configurado no servidor (falta DERIV_MARKUP_TOKEN).',
    });
    return;
  }

  if (!NEXORA_APP_ID) {
    res.status(500).json({ error: 'DERIV_APP_ID_MISSING', message: 'Falta DERIV_APP_ID no servidor.' });
    return;
  }

  try {
    const deriv = new DerivAPIService(config.deriv.markupToken);
    const result = await deriv.getMarkupStatistics(dateFrom, dateTo);
    // Só a app Nexora IA: comissões de outras apps do mesmo token nunca saem do servidor.
    const appRows = (result.data.breakdown ?? []).filter((r) => String(r.app_id) === NEXORA_APP_ID);
    const sum = (key: 'app_markup_usd' | 'volume_usd' | 'payout_usd' | 'contract_count') =>
      appRows.reduce((acc, r) => acc + (Number(r[key]) || 0), 0);
    const totalMarkup = sum('app_markup_usd');

    // Divisão em cêntimos; o último recebe o resto para a soma bater certo.
    const totalCents = Math.round(totalMarkup * 100);
    let usedCents = 0;
    const commissionSplit = COMMISSION_SHARES.map((s, i) => {
      const cents = i === COMMISSION_SHARES.length - 1
        ? totalCents - usedCents
        : Math.floor(totalCents * s.pct / 100);
      usedCents += cents;
      return { ...s, amount: cents / 100 };
    });

    logger.info('[Admin] Markup statistics consultadas', {
      admin: req.localUser?.email,
      dateFrom,
      dateTo,
      totalMarkup,
    });

    res.json({
      breakdown: appRows,
      total_app_markup_usd: totalMarkup,
      total_volume_usd: sum('volume_usd'),
      total_payout_usd: sum('payout_usd'),
      total_contract_count: sum('contract_count'),
      // Clientes podem repetir-se entre linhas: usa o maior valor
      total_client_count: appRows.reduce((max, r) => Math.max(max, Number(r.client_count) || 0), 0),
      date_from: dateFrom,
      date_to: dateTo,
      commission_split: commissionSplit,
    });
  } catch (error) {
    if (error instanceof DerivTokenExpiredError) {
      logger.warn('[Admin] Token de markup expirado/inválido', { admin: req.localUser?.email });
      res.status(424).json({
        error: 'DERIV_TOKEN_EXPIRED',
        message: 'O token da Deriv usado para o relatório de comissão expirou ou é inválido. Gera um novo em app.deriv.com/account/api-token (scope "Informações sobre o aplicativo") e atualiza DERIV_MARKUP_TOKEN no servidor.',
      });
      return;
    }
    logger.error('[Admin] Falha ao obter markup statistics', { error: (error as Error).message });
    res.status(502).json({ error: 'DERIV_REQUEST_FAILED', message: (error as Error).message });
  }
});

export default router;
