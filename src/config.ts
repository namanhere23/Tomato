import type { ApiConfig } from './api.js';

export function required(name: string) {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
}

export function positiveNumber(name: string, fallback: number) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isFinite(value) || value <= 0) throw new Error(`${name} must be positive`);
  return value;
}

export function apiConfig(logger: boolean): ApiConfig {
  const jwtSecret = required('JWT_SECRET');
  if (jwtSecret.length < 32) throw new Error('JWT_SECRET must be at least 32 characters');
  return {
    jwtSecret,paymentSecret:required('PAYMENT_WEBHOOK_SECRET'),
    evalHooks:process.env.ENABLE_EVAL_HOOKS === 'true',logger,
    dispatchRadius:positiveNumber('DISPATCH_RADIUS_METERS',5000),
    support:{ targetMinutes:positiveNumber('DELIVERY_TARGET_MINUTES',30),apiKey:process.env.META_API_KEY,model:process.env.META_MODEL ?? 'muse-spark-1.3',
      speed:positiveNumber('ETA_CITY_SPEED_MPS',7),roadFactor:positiveNumber('ETA_ROAD_FACTOR',1.25) }
  };
}

export function apiAddress() {
  return { port:positiveNumber('PORT',3000),host:process.env.HOST ?? '0.0.0.0' };
}
