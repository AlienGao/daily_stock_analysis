// 拼音搜索（首字母 / 全拼），用于股票与分类名称的本地匹配
import { pinyin } from 'pinyin-pro';

const pinyinCache = new Map<string, [string, string]>();

/** 返回 [拼音首字母, 全拼]，均为小写；按名称缓存 */
export function pinyinKeys(name: string): [string, string] {
  let hit = pinyinCache.get(name);
  if (!hit) {
    const base = { toneType: 'none' as const, type: 'array' as const, nonZh: 'consecutive' as const };
    const full = pinyin(name, base).join('').toLowerCase();
    const ini = pinyin(name, { ...base, pattern: 'first' }).join('').toLowerCase();
    hit = [ini, full];
    pinyinCache.set(name, hit);
  }
  return hit;
}

/**
 * 匹配原文或拼音：关键词需已转小写（调用方通常先用 normalizeQuery 规范化）。
 * 支持原文包含、拼音首字母包含和全拼包含。
 */
export function matchesPinyinKeyword(keyword: string, text?: string | null): boolean {
  if (!text) return false;
  if (text.toLowerCase().includes(keyword)) return true;
  const [ini, full] = pinyinKeys(text);
  return ini.includes(keyword) || full.includes(keyword);
}
