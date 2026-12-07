import { randomInt } from 'node:crypto';

const LOG_ID_CHARACTERS = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';

export function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function userId(value) {
  if (typeof value !== 'string' && !Number.isSafeInteger(value)) return '';
  const id = String(value).trim().replace(/^0+/, '');
  return /^[1-9]\d*$/.test(id) ? id : '';
}

export function logId(value) {
  if (typeof value === 'string' && value.length && !/[\s\u0000-\u001f\u007f-\u009f]/u.test(value)) return value;
  const time = new Date(Date.now() + 8 * 3600 * 1000).toISOString().slice(8, 23).replace(/\D/g, '');
  const suffix = Array.from({ length: 3 }, () => LOG_ID_CHARACTERS[randomInt(LOG_ID_CHARACTERS.length)]).join('');
  return 'L' + time + suffix;
}

function memoryNumber(value) {
  if (typeof value === 'string' && /^\d+$/.test(value)) value = Number(value);
  return Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function validShopId(id) {
  return typeof id === 'string' && Boolean(id.trim()) && [...id].length <= 100 && !/[\x00-\x1f\uD800-\uDFFF]/u.test(id);
}

function validShop(shop) {
  return isRecord(shop) && Object.keys(shop).length === 2 && Number.isSafeInteger(shop.third_type) && shop.third_type > 0 &&
    Array.isArray(shop.third_shop_ids) && shop.third_shop_ids.every(validShopId);
}

export function parseStatus(body) {
  if (!isRecord(body)) return null;
  const total = memoryNumber(body.total_memory_mb);
  const used = memoryNumber(body.used_memory_mb);
  const available = memoryNumber(body.available_memory_mb);
  if (!total || used === null || available === null) return null;
  if (body.browser_type != null && typeof body.browser_type !== 'string') return null;
  const shops = Object.hasOwn(body, 'shops') ? body.shops : [];
  if (!Array.isArray(shops) || !shops.every(validShop)) return null;
  const browser_type = body.browser_type ?? 'chrome';
  return { total_memory_mb: total, used_memory_mb: used, available_memory_mb: available, browser_type, shops };
}
