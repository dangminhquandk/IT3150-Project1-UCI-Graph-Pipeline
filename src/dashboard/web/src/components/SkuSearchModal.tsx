import { useEffect, useRef, useState } from "react";
import { ArrowRight, Search, X } from "lucide-react";
import { api } from "../lib/api";
import { fmtGbp, fmtInt } from "../lib/format";
import type { ProductMetricRow } from "../types/api";

interface SkuSearchModalProps {
  open: boolean;
  onClose: () => void;
  onSelectSku: (productId: string) => void;
}

export default function SkuSearchModal({
  open,
  onClose,
  onSelectSku,
}: SkuSearchModalProps) {
  const [query, setQuery] = useState("");
  const [results, setResults] = useState<ProductMetricRow[]>([]);
  const [loading, setLoading] = useState(false);
  const [activeIdx, setActiveIdx] = useState(0);
  const inputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setActiveIdx(0);
    const id = window.setTimeout(() => inputRef.current?.focus(), 20);
    return () => window.clearTimeout(id);
  }, [open]);

  useEffect(() => {
    if (!open) return;
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      setLoading(true);
      api
        .searchProducts(query, 12, controller.signal)
        .then((res) => {
          setResults(res.results);
          setActiveIdx(0);
        })
        .catch(() => {
          /* yêu cầu cũ đã bị hủy */
        })
        .finally(() => setLoading(false));
    }, 120);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [open, query]);

  useEffect(() => {
    if (!open) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        onClose();
      } else if (e.key === "ArrowDown") {
        e.preventDefault();
        setActiveIdx((i) => Math.min(i + 1, Math.max(results.length - 1, 0)));
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        setActiveIdx((i) => Math.max(i - 1, 0));
      } else if (e.key === "Enter" && results[activeIdx]) {
        e.preventDefault();
        onSelectSku(results[activeIdx].product_id);
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, results, activeIdx, onClose, onSelectSku]);

  if (!open) return null;

  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center bg-ink/30 px-4 pt-[12vh]"
      onMouseDown={onClose}
      role="dialog"
      aria-modal="true"
      aria-label="Tìm nhanh mã sản phẩm SKU"
    >
      <div
        className="w-full max-w-[600px] overflow-hidden rounded-md border border-hairline bg-canvas"
        onMouseDown={(e) => e.stopPropagation()}
      >
        <div className="flex items-center gap-3 border-b border-hairline px-4 py-3">
          <Search className="h-4 w-4 shrink-0 text-muted stroke-[1.75]" />
          <input
            ref={inputRef}
            id="sku-search-input"
            name="skuSearch"
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Nhập mã StockCode, tên sản phẩm hoặc tên cụm (vd: 22423, tea, heart)..."
            className="w-full bg-transparent text-[14px] text-ink placeholder:text-muted/70 focus:outline-none"
          />
          <button
            type="button"
            onClick={onClose}
            className="rounded-sm p-1 text-muted hover:bg-surface hover:text-ink focus:outline-none"
            aria-label="Đóng"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="max-h-[380px] overflow-y-auto divide-y divide-hairline/60">
          {loading && results.length === 0 ? (
            <div className="px-4 py-6 text-center text-[13px] text-muted">
              Đang tìm trong danh mục 4,743 SKU...
            </div>
          ) : results.length === 0 ? (
            <div className="px-4 py-8 text-center text-[13px] text-muted">
              Không tìm thấy sản phẩm khớp với “{query}”.
            </div>
          ) : (
            results.map((item, idx) => {
              const selected = idx === activeIdx;
              return (
                <button
                  key={item.product_id}
                  type="button"
                  onMouseEnter={() => setActiveIdx(idx)}
                  onClick={() => {
                    onSelectSku(item.product_id);
                    onClose();
                  }}
                  className={`flex w-full items-center justify-between gap-4 px-4 py-2.5 text-left transition-colors ${
                    selected ? "bg-surface" : "bg-canvas hover:bg-surface/60"
                  }`}
                >
                  <div className="min-w-0 flex-1">
                    <div className="flex items-baseline gap-2.5">
                      <span className="font-mono text-[12.5px] font-semibold text-crimson tabular-nums">
                        {item.product_id}
                      </span>
                      <span className="truncate text-[13.5px] text-ink">
                        {item.product_name}
                      </span>
                    </div>
                    <div className="mt-0.5 flex flex-wrap items-center gap-x-3 gap-y-0.5 text-[11.5px] text-muted tabular-nums">
                      <span>Hạng W-PR #{item.weighted_rank}</span>
                      <span>·</span>
                      <span>{fmtInt(item.total_orders)} đơn</span>
                      <span>·</span>
                      <span>{fmtGbp(item.total_revenue)}</span>
                      <span>·</span>
                      <span className="truncate">{item.community_label}</span>
                    </div>
                  </div>
                  <ArrowRight
                    className={`h-3.5 w-3.5 shrink-0 transition-opacity ${
                      selected ? "text-crimson opacity-100" : "text-muted opacity-40"
                    }`}
                  />
                </button>
              );
            })
          )}
        </div>

        <div className="flex items-center justify-between border-t border-hairline bg-surface/50 px-4 py-2 text-[11px] text-muted">
          <span>Dùng ↑ ↓ để chọn, Enter để xoay tâm đồ thị, Esc để đóng.</span>
          <span className="tabular-nums">{results.length} kết quả</span>
        </div>
      </div>
    </div>
  );
}
