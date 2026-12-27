import { useEffect, useState } from "react";
import { ArrowLeft, Maximize2, Search, X } from "lucide-react";
import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import EgoNetworkSvg from "../components/EgoNetworkSvg";
import { api } from "../lib/api";
import { fmtDec, fmtGbp, fmtInt, titleCaseWords } from "../lib/format";

function SciNotation({ value }: { value: number }) {
  if (!value) return <>0</>;
  const exp = Math.floor(Math.log10(Math.abs(value)));
  const mant = value / Math.pow(10, exp);
  return (
    <span className="tabular-nums text-ink font-medium">
      {mant.toFixed(3)}×10<sup>{exp}</sup>
    </span>
  );
}
import type { EgoGraphResponse, GraphSummaryResponse } from "../types/api";

interface GraphTabProps {
  anchorSku: string;
  onChangeAnchorSku: (sku: string) => void;
  onOpenSearch: () => void;
}

export default function GraphTab({
  anchorSku,
  onChangeAnchorSku,
  onOpenSearch,
}: GraphTabProps) {
  const [summary, setSummary] = useState<GraphSummaryResponse | null>(null);
  const [ego, setEgo] = useState<EgoGraphResponse | null>(null);
  const [showMotifs, setShowMotifs] = useState(true);
  const [fullscreenOpen, setFullscreenOpen] = useState(false);
  const [tableHoveredSku, setTableHoveredSku] = useState<string | null>(null);
  const [history, setHistory] = useState<string[]>([]);
  const [subView, setSubView] = useState<"gainers" | "top_wpr" | "communities">("gainers");
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    api
      .graphSummary(controller.signal)
      .then(setSummary)
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === "AbortError") return;
        setError(err instanceof Error ? err.message : String(err));
      });
    return () => controller.abort();
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    setError(null);
    setTableHoveredSku(null);
    api
      .graphEgo(anchorSku, controller.signal)
      .then(setEgo)
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === "AbortError") return;
        setError(err instanceof Error ? err.message : String(err));
      });
    return () => controller.abort();
  }, [anchorSku]);

  useEffect(() => {
    if (!fullscreenOpen) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setFullscreenOpen(false);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [fullscreenOpen]);

  const pivotToSku = (nextSku: string) => {
    if (nextSku === anchorSku) return;
    setHistory((prev) => [...prev.slice(-8), anchorSku]);
    onChangeAnchorSku(nextSku);
  };

  const goBack = () => {
    if (history.length === 0) return;
    const prev = history[history.length - 1];
    setHistory((h) => h.slice(0, -1));
    onChangeAnchorSku(prev);
  };

  if (error && !summary) {
    return (
      <div className="border-t border-crimson/40 py-8 text-[14px] text-crimson">
        Không thể tải dữ liệu đồ thị: {error}
      </div>
    );
  }
  if (!summary) {
    return <div className="py-16 text-[14px] text-muted">Đang tải dữ liệu đồ thị &amp; Weighted PageRank...</div>;
  }

  return (
    <div>
      {/* Phần mở đầu */}
      <section className="border-b border-hairline pb-6">
        <h1 className="font-serif text-[28px] font-semibold leading-tight tracking-tight text-ink sm:text-[32px]">
          Đồ thị đồng mua hàng, Weighted PageRank &amp; gợi ý 2 bước
        </h1>
        <p className="mt-2.5 max-w-[82ch] text-[15px] leading-relaxed text-muted">
          Bản cài Weighted PageRank trên PySpark và mảng nén CSR trùng khớp tới sai số L₁ ={" "}
          <SciNotation value={summary.spark_csr_l1_diff} />{" "}
          và bảo toàn tổng xác suất bằng{" "}
          <span className="tabular-nums text-ink font-medium">{summary.total_mass.toFixed(6)}</span>{" "}
          qua {summary.convergence.length} vòng lặp.
        </p>
        <p className="mt-2 text-[13px] text-muted tabular-nums">
          Quy mô đồ thị:{" "}
          <span className="font-medium text-ink">{fmtInt(summary.product_count)}</span> SKU ·{" "}
          <span className="font-medium text-ink">{fmtInt(summary.community_count)}</span> cụm LPA ·{" "}
          <span className="font-medium text-ink">{fmtInt(summary.motif_count)}</span> gợi ý 2 bước
        </p>
      </section>

      {/* Thanh điều khiển chọn SKU & quay lại lịch sử */}
      <section className="flex flex-wrap items-center justify-between gap-3 border-b border-hairline py-3.5">
        <div className="flex flex-wrap items-center gap-2.5">
          {history.length > 0 && (
            <button
              type="button"
              onClick={goBack}
              className="inline-flex items-center gap-1 rounded-sm border border-hairline bg-canvas px-2.5 py-1.5 text-[12.5px] text-muted hover:border-ink/40 hover:text-ink"
            >
              <ArrowLeft className="h-3.5 w-3.5" />
              Quay lại {history[history.length - 1]}
            </button>
          )}

          <button
            type="button"
            onClick={onOpenSearch}
            className="inline-flex items-center gap-2 rounded-sm border border-hairline bg-surface/60 px-3 py-1.5 text-[13px] text-ink hover:border-ink/40"
          >
            <Search className="h-3.5 w-3.5 text-muted" />
            <span className="font-mono font-semibold text-crimson">{anchorSku}</span>
            <span className="max-w-[230px] truncate text-muted">
              — {ego?.anchor.product_name ?? "Đang tải..."}
            </span>
          </button>

          <div className="hidden items-center gap-1 pl-1 md:flex">
            {summary.featured_products.map((fp) => {
              const active = fp.product_id === anchorSku;
              return (
                <button
                  key={fp.product_id}
                  type="button"
                  onClick={() => pivotToSku(fp.product_id)}
                  className={`rounded-sm px-2 py-1 text-[11.5px] font-mono transition-colors ${
                    active
                      ? "bg-ink text-canvas"
                      : "text-muted hover:bg-surface hover:text-ink"
                  }`}
                  title={fp.product_name}
                >
                  {fp.product_id}
                </button>
              );
            })}
          </div>
        </div>

        <div className="flex items-center gap-4">
          <label className="inline-flex cursor-pointer items-center gap-2 text-[12.5px] text-ink select-none">
            <input
              id="toggle-motifs-inline"
              name="showMotifsInline"
              type="checkbox"
              checked={showMotifs}
              onChange={(e) => setShowMotifs(e.target.checked)}
              className="h-3.5 w-3.5 accent-moss"
            />
            <span>Hiện cầu nối 2 bước</span>
          </label>

          <button
            type="button"
            onClick={() => setFullscreenOpen(true)}
            className="inline-flex items-center gap-1.5 rounded-sm border border-hairline bg-canvas px-3 py-1.5 text-[12.5px] font-medium text-ink hover:border-ink/45 hover:bg-surface/60"
          >
            <Maximize2 className="h-3.5 w-3.5 stroke-[1.75]" />
            <span>Phóng to đồ thị</span>
          </button>
        </div>
      </section>

      {/* Lưới bất đối xứng 62/38 */}
      <section className="mt-6 grid grid-cols-1 gap-8 lg:grid-cols-12">
        {/* Cột trái: Đồ thị Ego-Network SVG 2 vòng */}
        <div className="lg:col-span-7 xl:col-span-8">
          {ego ? (
            <EgoNetworkSvg
              data={ego}
              showMotifs={showMotifs}
              onSelectSku={pivotToSku}
              externalHoveredId={tableHoveredSku}
              onHoverSku={setTableHoveredSku}
            />
          ) : (
            <div className="flex h-[500px] items-center justify-center rounded-sm border border-hairline bg-surface/35 text-[13.5px] text-muted">
              Đang dựng Ego-Network cho {anchorSku}...
            </div>
          )}
        </div>

        {/* Cột phải: Bảng gợi ý 2-Hop Motif & biểu đồ hội tụ L1 */}
        <div className="space-y-7 lg:col-span-5 xl:col-span-4">
          <div>
            <div className="mb-2.5 flex items-baseline justify-between gap-2 border-b border-ink/20 pb-1.5">
              <h2 className="font-serif text-[17.5px] font-semibold text-ink">
                Gợi ý bắc cầu 2 bước (A → B → C)
              </h2>
              <span className="text-[11px] text-muted tabular-nums">
                {ego?.motif_recommendations.length ?? 0} mục
              </span>
            </div>

            {ego && ego.motif_recommendations.length > 0 ? (
              <div className="overflow-x-auto">
                <table className="w-full text-[12px] tabular-nums">
                  <thead>
                    <tr className="border-b border-hairline bg-surface/75 text-[11px] font-medium text-muted">
                      <th
                        className="cursor-help py-1.5 pl-1.5 text-left underline decoration-dotted decoration-ink/30 underline-offset-2"
                        title="Món trung gian (B) hay được mua cùng sản phẩm tâm A"
                      >
                        Qua cầu B
                      </th>
                      <th
                        className="cursor-help py-1.5 px-1.5 text-left underline decoration-dotted decoration-ink/30 underline-offset-2"
                        title="Món gợi ý bán chéo (C) gắn chặt với B và chưa xuất hiện trực tiếp cạnh A"
                      >
                        Gợi ý C
                      </th>
                      <th
                        className="cursor-help py-1.5 px-1.5 text-right underline decoration-dotted decoration-ink/30 underline-offset-2"
                        title="Độ gắn kết B → C: mạnh gấp bao nhiêu lần so với mua ngẫu nhiên (vd 10.0 = gấp 10 lần)"
                      >
                        Lift
                      </th>
                      <th
                        className="cursor-help py-1.5 pr-1.5 text-right underline decoration-dotted decoration-ink/30 underline-offset-2"
                        title="Điểm ưu tiên tổng hợp (từ trọng số cầu nối & Weighted PageRank) để xếp hạng Top 5"
                      >
                        Score
                      </th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-hairline/70">
                    {ego.motif_recommendations.map((m) => (
                      <tr
                        key={`${m.bridge_product_id}-${m.recommended_product_id}`}
                        onMouseEnter={() => setTableHoveredSku(m.recommended_product_id)}
                        onMouseLeave={() => setTableHoveredSku(null)}
                        onClick={() => pivotToSku(m.recommended_product_id)}
                        className={`cursor-pointer transition-colors ${
                          tableHoveredSku === m.recommended_product_id
                            ? "bg-surface/80"
                            : "hover:bg-surface/65"
                        }`}
                        title={`Nhấn để xoay tâm sang ${m.recommended_product_id}`}
                      >
                        <td className="py-2 pl-1.5 font-mono text-[11.5px] text-teal">
                          {m.bridge_product_id}
                        </td>
                        <td className="py-2 px-1.5">
                          <div className="font-mono text-[11.5px] font-semibold text-moss">
                            {m.recommended_product_id}
                          </div>
                          <div
                            className="max-w-[160px] truncate text-[11px] text-muted"
                            title={titleCaseWords(m.recommended_name)}
                          >
                            {titleCaseWords(m.recommended_name)}
                          </div>
                        </td>
                        <td className="py-2 px-1.5 text-right text-ink">
                          {fmtDec(m.bc_lift, 2)}
                        </td>
                        <td className="py-2 pr-1.5 text-right font-medium text-ink">
                          {m.cross_sell_score.toFixed(3)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : (
              <p className="py-4 text-[12.5px] text-muted">
                Sản phẩm này chưa có gợi ý bắc cầu 2 bước thỏa ngưỡng (chọn mã khác như{" "}
                <button
                  type="button"
                  onClick={() => pivotToSku("22423")}
                  className="font-mono text-crimson underline underline-offset-2"
                >
                  22423
                </button>
                {" "}hoặc{" "}
                <button
                  type="button"
                  onClick={() => pivotToSku("85099B")}
                  className="font-mono text-crimson underline underline-offset-2"
                >
                  85099B
                </button>
                ).
              </p>
            )}
          </div>

          {/* Biểu đồ thu gọn theo dõi hội tụ L1 */}
          <div>
            <div className="mb-1 flex items-baseline justify-between gap-2 border-b border-ink/20 pb-1.5">
              <h2 className="font-serif text-[17.5px] font-semibold text-ink">
                Đường cong hội tụ L₁ ({summary.convergence.length} vòng)
              </h2>
              <span className="text-[11px] text-muted">log-scale</span>
            </div>
            <p className="mb-1 text-[11.5px] text-muted">
              Chuẩn dư giảm dần sát 0 — thứ hạng Weighted PageRank đã hội tụ ổn định.
            </p>
            <div className="h-[195px] w-full pt-1">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart
                  data={summary.convergence}
                  margin={{ top: 8, right: 10, left: -12, bottom: 2 }}
                >
                  <CartesianGrid stroke="#E4DDD2" strokeDasharray="3 3" />
                  <XAxis
                    dataKey="iteration"
                    axisLine={{ stroke: "#D6CFC2" }}
                    tickLine={false}
                    tick={{ fill: "#57534E", fontSize: 11 }}
                  />
                  <YAxis
                    scale="log"
                    domain={[0.001, 1]}
                    allowDataOverflow
                    axisLine={false}
                    tickLine={false}
                    tick={{ fill: "#57534E", fontSize: 10.5 }}
                    tickFormatter={(v: number) => (v >= 0.1 ? v.toFixed(1) : v.toExponential(0))}
                  />
                  <Tooltip
                    content={({ active, payload }) => {
                      if (!active || !payload?.length) return null;
                      const c = payload[0].payload as GraphSummaryResponse["convergence"][number];
                      return (
                        <div className="rounded-sm border border-hairline bg-canvas px-2.5 py-2 text-[11.5px] tabular-nums">
                          <div className="font-medium text-ink">Vòng {c.iteration}</div>
                          <div className="text-muted">Spark L₁: {c.l1_residual.toFixed(6)}</div>
                          <div className="text-muted">CSR L₁: {c.csr_l1_residual.toFixed(6)}</div>
                          <div className="text-muted">∑PR: {c.total_mass.toFixed(6)}</div>
                        </div>
                      );
                    }}
                  />
                  <Line
                    type="monotone"
                    dataKey="l1_residual"
                    stroke="#335C67"
                    strokeWidth={2}
                    dot={{ r: 2.8, fill: "#335C67" }}
                    name="PySpark L1"
                  />
                  <Line
                    type="monotone"
                    dataKey="csr_l1_residual"
                    stroke="#9B2226"
                    strokeWidth={1.3}
                    strokeDasharray="4 3"
                    dot={false}
                    name="CSR L1"
                  />
                </LineChart>
              </ResponsiveContainer>
            </div>
            <p className="mt-1.5 text-[11.5px] leading-relaxed text-muted tabular-nums">
              ∑PR = {summary.total_mass.toFixed(6)} · |V| = {fmtInt(summary.product_count)} ·{" "}
              {fmtInt(summary.community_count)} cụm LPA · {fmtInt(summary.motif_count)} gợi ý Motif
            </p>
          </div>
        </div>
      </section>

      {/* Các bảng tham chiếu phía dưới: Weighted vs Unweighted & cụm LPA */}
      <section className="mt-12 border-t border-hairline pt-6">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-6 border-b border-hairline">
            {(
              [
                { id: "gainers", label: "Tăng hạng khi xét trọng số" },
                { id: "top_wpr", label: "Top Weighted PageRank" },
                { id: "communities", label: `Cụm LPA (${summary.community_count})` },
              ] as const
            ).map((t) => (
              <button
                key={t.id}
                type="button"
                onClick={() => setSubView(t.id)}
                className={`relative pb-2 text-[13.5px] transition-colors ${
                  subView === t.id ? "font-medium text-ink" : "text-muted hover:text-ink"
                }`}
              >
                {t.label}
                {subView === t.id && (
                  <span className="absolute inset-x-0 bottom-0 h-[2px] bg-crimson" />
                )}
              </button>
            ))}
          </div>
          <span className="text-[11.5px] text-muted">
            Nhấn vào một dòng sản phẩm để xem Ego-Network tương ứng
          </span>
        </div>

        {subView === "communities" ? (
          <div>
            <div className="overflow-x-auto">
              <table className="w-full text-[12.5px] tabular-nums">
                <thead>
                  <tr className="border-b border-hairline bg-surface/75 text-[11.5px] font-medium text-muted">
                    <th className="py-2 pl-2 text-left">Nhãn cụm LPA</th>
                    <th className="py-2 px-2 text-left">Từ khóa đặc trưng</th>
                    <th className="py-2 px-2 text-right">Số SKU</th>
                    <th className="py-2 px-2 text-right">Cạnh nội cụm</th>
                    <th className="py-2 px-2 text-left">Tâm cụm</th>
                    <th className="py-2 pr-2 text-right">Tổng doanh thu</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-hairline/70">
                  {summary.communities.slice(0, 15).map((c) => (
                    <tr
                      key={c.community_id}
                      onClick={() => pivotToSku(c.top_anchor_product_id)}
                      className="cursor-pointer hover:bg-surface/45"
                    >
                      <td className="py-2.5 pl-2 font-medium text-ink">{c.community_label}</td>
                      <td className="py-2.5 px-2 text-muted">{c.top_keywords}</td>
                      <td className="py-2.5 px-2 text-right text-ink">{fmtInt(c.product_count)}</td>
                      <td className="py-2.5 px-2 text-right text-muted">{fmtInt(c.edge_count)}</td>
                      <td className="py-2.5 px-2">
                        <span className="font-mono text-[11.5px] text-crimson mr-1.5">
                          {c.top_anchor_product_id}
                        </span>
                        <span className="text-muted">{titleCaseWords(c.top_anchor_product_name)}</span>
                      </td>
                      <td className="py-2.5 pr-2 text-right font-medium text-ink">
                        {fmtGbp(c.total_revenue)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {summary.communities.length > 0 && summary.product_count > 0 && (() => {
              const c0 = summary.communities[0];
              const pct = ((c0.product_count / summary.product_count) * 100).toFixed(1);
              return (
                <p className="mt-2.5 text-[11.5px] italic leading-relaxed text-muted tabular-nums">
                  Lưu ý: Cụm #1 chiếm {pct}% ({fmtInt(c0.product_count)}/{fmtInt(summary.product_count)} SKU) vì dữ liệu bán buôn có các sản phẩm đầu mối (như{" "}
                  <span className="font-mono not-italic text-ink">{c0.top_anchor_product_id}</span>) nối thông nhiều hóa đơn.
                </p>
              );
            })()}
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-[12.5px] tabular-nums">
              <thead>
                <tr className="border-b border-hairline bg-surface/75 text-[11.5px] font-medium text-muted">
                  <th className="py-2 pl-2 text-left">StockCode</th>
                  <th className="py-2 px-2 text-left">Tên sản phẩm</th>
                  <th className="py-2 px-2 text-right">Hạng UW → W</th>
                  <th className="py-2 px-2 text-right">Chênh lệch Δ</th>
                  <th className="py-2 px-2 text-right">Weighted PR</th>
                  <th className="py-2 px-3 text-right">In / Out deg</th>
                  <th className="py-2 pl-4 pr-2 text-left">Cụm LPA</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-hairline/70">
                {(subView === "gainers" ? summary.top_rank_gainers : summary.top_weighted_products.slice(0, 15)).map(
                  (row) => (
                    <tr
                      key={row.product_id}
                      onClick={() => pivotToSku(row.product_id)}
                      className="cursor-pointer hover:bg-surface/45"
                    >
                      <td className="py-2.5 pl-2 font-mono text-[12px] font-semibold text-crimson">
                        {row.product_id}
                      </td>
                      <td className="py-2.5 px-2 text-ink">{titleCaseWords(row.product_name)}</td>
                      <td className="py-2.5 px-2 text-right text-muted">
                        #{row.unweighted_rank} → <span className="font-medium text-ink">#{row.weighted_rank}</span>
                      </td>
                      <td
                        className={`py-2.5 px-2 text-right font-medium ${
                          row.rank_delta > 0
                            ? "text-moss"
                            : row.rank_delta < 0
                            ? "text-crimson"
                            : "text-muted"
                        }`}
                      >
                        {row.rank_delta > 0 ? `+${row.rank_delta}` : row.rank_delta}
                      </td>
                      <td className="py-2.5 px-2 text-right text-ink">
                        {row.weighted_pagerank.toFixed(6)}
                      </td>
                      <td className="py-2.5 px-3 text-right text-muted">
                        {row.in_degree} / {row.out_degree}
                      </td>
                      <td className="py-2.5 pl-4 pr-2 text-muted">{row.community_label}</td>
                    </tr>
                  )
                )}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {/* Cửa sổ phóng to toàn màn hình phục vụ trình chiếu bảo vệ */}
      {fullscreenOpen && ego && (
        <div
          className="fixed inset-0 z-50 flex flex-col bg-canvas p-5 sm:p-8"
          role="dialog"
          aria-modal="true"
          aria-label="Chế độ trình chiếu Ego-Network"
        >
          <div className="mb-4 flex items-center justify-between border-b border-hairline pb-3">
            <div>
              <h2 className="font-serif text-[22px] font-semibold text-ink">
                Ego-Network: <span className="font-mono text-crimson">{ego.anchor.product_id}</span>{" "}
                — {ego.anchor.product_name}
              </h2>
              <p className="text-[12.5px] text-muted tabular-nums">
                Hạng W-PR #{ego.anchor.weighted_rank} · W-PR {ego.anchor.weighted_pagerank.toFixed(6)} ·{" "}
                {fmtInt(ego.anchor.total_orders)} đơn · Nhấn nút B/C để xoay tâm · Esc để thoát
              </p>
            </div>
            <div className="flex items-center gap-4">
              <label className="inline-flex cursor-pointer items-center gap-2 text-[13px] text-ink">
                <input
                  id="toggle-motifs-fullscreen"
                  name="showMotifsFullscreen"
                  type="checkbox"
                  checked={showMotifs}
                  onChange={(e) => setShowMotifs(e.target.checked)}
                  className="h-3.5 w-3.5 accent-moss"
                />
                <span>Hiện cầu nối 2 bước</span>
              </label>
              <button
                type="button"
                onClick={() => setFullscreenOpen(false)}
                className="inline-flex items-center gap-1.5 rounded-sm border border-hairline px-3 py-1.5 text-[13px] text-ink hover:bg-surface"
              >
                <X className="h-4 w-4" />
                <span>Đóng</span>
              </button>
            </div>
          </div>

          <div className="flex-1 min-h-0">
            <EgoNetworkSvg
              data={ego}
              showMotifs={showMotifs}
              onSelectSku={pivotToSku}
              fullscreen
            />
          </div>
        </div>
      )}
    </div>
  );
}
