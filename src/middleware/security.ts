import express, { Request, Response, NextFunction, RequestHandler } from 'express';
import helmet from 'helmet';
import cors from 'cors';
import rateLimit from 'express-rate-limit';
import { createHash } from 'crypto';
import { config } from '@config/index.js';
import logger from '@utils/logger.js';

// Helmet middleware
export const helmetMiddleware = helmet({
  contentSecurityPolicy: {
    directives: {
      defaultSrc: ["'self'"],
      scriptSrc: ["'self'", "'unsafe-inline'"],
      styleSrc: ["'self'", "'unsafe-inline'"],
      imgSrc: ["'self'", 'data:', 'https:'],
    },
  },
  // FIX: o frontend está noutro domínio. O valor por defeito do Helmet
  // ('same-origin') causa ERR_BLOCKED_BY_RESPONSE.NotSameOrigin.
  crossOriginResourcePolicy: { policy: 'cross-origin' },
  hsts: {
    maxAge: 31536000,
    includeSubDomains: true,
    preload: true,
  },
  frameguard: { action: 'deny' },
  noSniff: true,
  xssFilter: true,
});

// ── CORS ─────────────────────────────────────────────────────

// Expande cada origin configurada para incluir a variante com e sem
// "www." — evita bloquear pedidos por engano quando o DNS aponta as
// duas formas (nexoraforex.pro e www.nexoraforex.pro) mas só uma
// delas foi definida nas env vars.
// Devolve sempre "protocolo//host", sem "/" no fim, que é o formato
// do cabeçalho Origin enviado pelo browser.
function withWwwVariants(url: string): string[] {
  try {
    const u = new URL(url);
    const bareHost = u.host.replace(/^www\./, '');
    const wwwHost = `www.${bareHost}`;
    return [
      `${u.protocol}//${bareHost}`,
      `${u.protocol}//${wwwHost}`,
    ];
  } catch {
    return [url];
  }
}

// IMPORTANTE: config.security.corsOrigin (env var CORS_ORIGIN) NÃO é
// usado aqui — as origens permitidas vêm de config.frontend.url e
// config.frontend.prodUrl. Para mudar o domínio aceite pelo CORS,
// atualiza FRONTEND_URL / FRONTEND_PROD_URL no .env, não CORS_ORIGIN.
const configuredOrigins = [
  config.frontend.url,
  config.frontend.prodUrl,
  'http://localhost:3000',
  'http://localhost:3001',
  'http://localhost:5173', // Vite (desenvolvimento local)
];

const allowedOrigins = Array.from(
  new Set(configuredOrigins.flatMap(withWwwVariants)),
);

// CORS middleware
export const corsMiddleware = cors({
  origin: (origin: string | undefined, callback: (err: Error | null, allow?: boolean) => void) => {
    if (!origin || allowedOrigins.includes(origin)) {
      callback(null, true);
    } else {
      logger.warn('CORS bloqueado', { origin });
      callback(new Error('CORS not allowed'));
    }
  },
  credentials: true,
  methods: ['GET', 'POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS'],
  // FIX: 'Deriv-App-ID' exigido pela Deriv em chamadas REST.
  // FIX: 'x-cr' — usado por api.checkAdmin() no frontend.
  // FIX: 'x-local-authorization' — usado por fetchWithLocalAuth()
  // no frontend (sessão do login local: /api/auth/me e todas as
  // rotas /api/admin/users/*). Sem estar aqui, o browser bloqueia
  // o preflight CORS antes mesmo do pedido chegar ao backend
  // (erro visto: "Request header field x-local-authorization is
  // not allowed by Access-Control-Allow-Headers").
  allowedHeaders: [
    'Content-Type',
    'Authorization',
    'Deriv-App-ID',
    'x-cr',
    'x-local-authorization',
  ],
  maxAge: 86400,
});

// ── Rate limiting ────────────────────────────────────────────

// IP real do cliente. Atrás da Cloudflare, req.ip é o IP do nó da
// Cloudflare (172.68.x.x / 104.23.x.x) e o X-Forwarded-For pode ser
// forjado pelo cliente. O cabeçalho cf-connecting-ip é definido pela
// Cloudflare e não pode ser forjado por quem passa por ela.
export function clientIp(req: Request): string {
  const cf = req.headers['cf-connecting-ip'];
  if (typeof cf === 'string' && cf) return cf;
  return req.ip || 'unknown';
}

// Chave por utilizador (hash do token de sessão) quando existe, senão por IP.
// O hash evita guardar o token em memória/logs.
function limiterKey(req: Request): string {
  const token =
    (req.headers['x-local-authorization'] as string | undefined) ||
    (req.headers.authorization as string | undefined);
  if (token) return `u:${createHash('sha256').update(token).digest('hex').slice(0, 24)}`;
  return `ip:${clientIp(req)}`;
}

const createRateLimiter = (
  windowMs: number,
  max: number,
  keyGenerator: (req: Request) => string = (req) => `ip:${clientIp(req)}`,
) =>
  rateLimit({
    windowMs,
    max,
    message: 'Too many requests, please try again later.',
    standardHeaders: true,
    legacyHeaders: false,
    skip: (_req: Request) => config.server.isDevelopment,
    keyGenerator,
    handler: (req: Request, res: Response) => {
      logger.warn('Rate limit exceeded', { ip: clientIp(req), path: req.originalUrl.split('?')[0] });
      const rl = (req as any).rateLimit;
      res.status(429).json({
        error: 'Too many requests',
        retryAfter: rl?.resetTime,
      });
    },
  });

// Rotas GET que o frontend consulta de forma repetida (polling).
// Têm limite próprio, por utilizador, para não gastarem o limite geral.
const POLL_PATHS = ['/api/copy/panel', '/api/notifications', '/api/online-count', '/api/accounts'];
const isPollingRequest = (req: Request): boolean => {
  if (req.method !== 'GET') return false;
  const p = req.originalUrl.split('?')[0].replace(/\/+$/, '');
  return POLL_PATHS.includes(p);
};

const generalLimiter = createRateLimiter(
  config.rateLimit.windowMs,
  config.rateLimit.maxRequests,
  limiterKey,
);
const pollLimiter = createRateLimiter(60 * 1000, 60, limiterKey); // 60 pedidos/min por utilizador

// Usado em server.ts como app.use(apiLimiter): escolhe o limite certo.
export const apiLimiter: RequestHandler = (req, res, next) =>
  (isPollingRequest(req) ? pollLimiter : generalLimiter)(req, res, next);

export const authLimiter = createRateLimiter(
  15 * 60 * 1000,
  30
);
export const wsLimiter = createRateLimiter(
  1000,
  10
);

// Request logging middleware
export const requestLoggerMiddleware = (
  req: Request,
  res: Response,
  next: NextFunction
) => {
  const start = Date.now();
  res.on('finish', () => {
    const duration = Date.now() - start;
    logger.info('Request completed', {
      method: req.method,
      path: req.path,
      statusCode: res.statusCode,
      duration: `${duration}ms`,
      ip: clientIp(req),
    });
  });
  next();
};

export const sanitizationMiddleware: RequestHandler = express.json({
  limit: '10mb',
});
export const urlEncodedMiddleware: RequestHandler = express.urlencoded({
  extended: true,
  limit: '10mb',
});
