/** 申万成分股中的退市股标记：Tushare 历史退市名称多带“(退市)”，退市整理期名称通常以“退”结尾。 */
export function isDelistedSwMemberName(name?: string | null): boolean {
  const text = (name ?? '').trim();
  return text.includes('退市') || text.endsWith('退');
}
