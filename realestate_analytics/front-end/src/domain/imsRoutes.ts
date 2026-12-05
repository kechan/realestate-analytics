const base = '/ims-property-type-mapping';
export const imsPaths = { uploads: `${base}/uploads`, table: base, heatmap: `${base}/heatmap` } as const;
export type ImsPage = keyof typeof imsPaths;

export function getImsPage(pathname: string): ImsPage | undefined {
  const path = pathname.replace(/\/$/, '');
  if (path === imsPaths.uploads) return 'uploads';
  if (path === imsPaths.heatmap) return 'heatmap';
  if (path === imsPaths.table || path === '/ims-mappings') return 'table';
}
