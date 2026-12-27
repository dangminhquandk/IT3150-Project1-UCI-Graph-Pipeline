// Tầng gọi API chỉ-đọc tới backend FastAPI (các endpoint /api/* phục vụ 4 tab giao diện)
import type {
  BatchResponse,
  BenchmarksResponse,
  EgoGraphResponse,
  GraphSummaryResponse,
  OverviewResponse,
  SearchProductsResponse,
} from "../types/api";

async function fetchJson<T>(url: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(url, { signal });
  if (!res.ok) {
    const detail = await res.text().catch(() => res.statusText);
    throw new Error(`HTTP ${res.status}: ${detail}`);
  }
  return (await res.json()) as T;
}

export const api = {
  overview: (signal?: AbortSignal) => fetchJson<OverviewResponse>("/api/overview", signal),
  batch: (signal?: AbortSignal) => fetchJson<BatchResponse>("/api/batch", signal),
  graphSummary: (signal?: AbortSignal) => fetchJson<GraphSummaryResponse>("/api/graph/summary", signal),
  graphEgo: (productId: string, signal?: AbortSignal) =>
    fetchJson<EgoGraphResponse>(`/api/graph/ego/${encodeURIComponent(productId)}`, signal),
  searchProducts: (q: string, limit = 20, signal?: AbortSignal) =>
    fetchJson<SearchProductsResponse>(
      `/api/products/search?q=${encodeURIComponent(q)}&limit=${limit}`,
      signal
    ),
  benchmarks: (signal?: AbortSignal) => fetchJson<BenchmarksResponse>("/api/benchmarks", signal),
};
