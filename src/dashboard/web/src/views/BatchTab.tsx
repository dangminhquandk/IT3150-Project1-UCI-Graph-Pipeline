import { useEffect, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { api } from "../lib/api";
import { fmtDec, fmtGbp, fmtInt, titleCaseWords } from "../lib/format";
import type { BatchResponse } from "../types/api";

const RFM_COLORS = ["#9B2226", "#335C67", "#B07D3B", "#A8A29E"];

export default function BatchTab() {
  const [data, setData] = useState<BatchResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [topLimit, setTopLimit] = useState<5 | 10 | 20>(10);

  useEffect(() => {
    const controller = new AbortController();
    api
      .batch(controller.signal)
      .then(setData)
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === "AbortError") return;
        setError(err instanceof Error ? err.message : String(err));
      });
    return () => controller.abort();
  }, []);

  if (error) {
    return (
      <div className="border-t border-crimson/40 py-8 text-[14px] text-crimson">
        Không thể tải dữ liệu Batch SQL: {error}
      </div>
    );
  }
  if (!data) {
    return <div className="py-16 text-[14px] text-muted">Đang đọc bảng doanh thu &amp; RFM...</div>;
  }

  const { summary, monthly_revenue: monthly, top_products: topProducts, countries, rfm_segments: rfm } = data;
  const visibleProducts = topProducts.slice(0, topLimit);
  const maxProdRev = Math.max(...visibleProducts.map((p) => p.total_revenue), 1);

  return (
    <div>
      {/* Phần mở đầu */}
      <section className="border-b border-hairline pb-6">
        <h1 className="font-serif text-[28px] font-semibold leading-tight tracking-tight text-ink sm:text-[32px]">
          Phân tích lô thuần Spark SQL &amp; phân khúc RFM
        </h1>
        <p className="mt-2.5 max-w-[82ch] text-[15px] leading-relaxed text-muted">
          {fmtInt(summary.completed_invoices)} hóa đơn hoàn tất tạo {fmtGbp(summary.total_revenue)} trong{" "}
          {summary.month_count} tháng; nhóm Champions chỉ chiếm{" "}
          {fmtDec(summary.champions_customer_share_pct, 1)}% khách hàng định danh nhưng đóng góp{" "}
          {fmtDec(summary.champions_revenue_share_pct, 2)}% doanh thu.
        </p>
      </section>

      {/* Dải chỉ số tóm tắt gọn trên một hàng */}
      <section className="grid grid-cols-2 border-b border-hairline py-5 md:grid-cols-4">
        <div className="py-1 md:pr-5">
          <div className="text-[12px] text-muted">Tháng cao điểm</div>
          <div className="mt-1 font-serif text-[23px] font-semibold text-crimson tabular-nums">
            {summary.peak_month} · {fmtGbp(summary.peak_revenue / 1e6, 2)}M
          </div>
          <div className="mt-1 text-[11.5px] text-muted tabular-nums">
            AOV {fmtGbp(summary.peak_aov, 2)} / đơn hoàn tất
          </div>
        </div>
        <div className="py-1 md:border-l md:border-hairline md:px-5">
          <div className="text-[12px] text-muted">Thị trường chính (UK)</div>
          <div className="mt-1 font-serif text-[23px] font-semibold text-ink tabular-nums">
            {fmtDec(summary.uk_share_pct, 2)}%
          </div>
          <div className="mt-1 text-[11.5px] text-muted tabular-nums">
            Trên tổng {summary.country_count} quốc gia
          </div>
        </div>
        <div className="py-1 md:border-l md:border-hairline md:px-5">
          <div className="text-[12px] text-muted">Khách hàng định danh RFM</div>
          <div className="mt-1 font-serif text-[23px] font-semibold text-ink tabular-nums">
            {fmtInt(summary.total_rfm_customers)}
          </div>
          <div className="mt-1 text-[11.5px] text-muted tabular-nums">
            Tổng chi tiêu {fmtGbp(summary.rfm_total_revenue)}
          </div>
        </div>
        <div className="py-1 md:border-l md:border-hairline md:pl-5">
          <div className="text-[12px] text-muted">Giá trị đơn hủy (‘C…’)</div>
          <div className="mt-1 font-serif text-[23px] font-semibold text-ink tabular-nums">
            {fmtGbp(summary.cancelled_value)}
          </div>
          <div className="mt-1 text-[11.5px] text-muted tabular-nums">
            {fmtInt(summary.cancelled_invoices)} hóa đơn trả/hủy
          </div>
        </div>
      </section>

      {/* Biểu đồ doanh thu 25 tháng trải rộng toàn hàng */}
      <section className="mt-8">
        <div className="mb-3 flex flex-wrap items-baseline justify-between gap-4 border-b border-ink/20 pb-2">
          <h2 className="font-serif text-[19px] font-semibold text-ink">
            Doanh thu theo tháng ({monthly[0]?.year_month} – {monthly[monthly.length - 1]?.year_month})
          </h2>
          <div className="flex items-center gap-4 text-[11.5px] text-muted">
            <span className="inline-flex items-center gap-1.5">
              <span className="h-2.5 w-2.5 rounded-[2px] bg-crimson" />
              Cao điểm ({summary.peak_month})
            </span>
            <span className="inline-flex items-center gap-1.5">
              <span className="h-2.5 w-2.5 rounded-[2px] bg-teal" />
              Tháng thường
            </span>
          </div>
        </div>

        <div className="h-[300px] w-full pt-2">
          <ResponsiveContainer width="100%" height="100%">
            <BarChart data={monthly} margin={{ top: 10, right: 12, left: 0, bottom: 20 }}>
              <CartesianGrid vertical={false} stroke="#E4DDD2" strokeDasharray="3 3" />
              <XAxis
                dataKey="year_month"
                axisLine={{ stroke: "#D6CFC2" }}
                tickLine={false}
                interval={0}
                angle={-30}
                textAnchor="end"
                height={42}
                tick={{ fill: "#57534E", fontSize: 10.5 }}
                tickFormatter={(val: string, idx: number) =>
                  idx % 2 === 0 || val === summary.peak_month ? val : ""
                }
              />
              <YAxis
                axisLine={false}
                tickLine={false}
                tick={{ fill: "#57534E", fontSize: 11.5 }}
                tickFormatter={(v: number) => `£${(v / 1e6).toFixed(1)}M`}
              />
              <Tooltip
                cursor={{ fill: "rgba(242, 239, 233, 0.72)" }}
                content={({ active, payload }) => {
                  if (!active || !payload?.length) return null;
                  const r = payload[0].payload as BatchResponse["monthly_revenue"][number];
                  return (
                    <div className="rounded-sm border border-hairline bg-canvas px-3 py-2 text-[12px] text-ink tabular-nums">
                      <div className="font-serif text-[13.5px] font-semibold">{r.year_month}</div>
                      <div className="mt-1 space-y-0.5 text-muted">
                        <div>Doanh thu: <span className="font-medium text-ink">{fmtGbp(r.gross_revenue, 2)}</span></div>
                        <div>Đơn hoàn tất: {fmtInt(r.completed_invoices)} · Hủy: {fmtInt(r.cancelled_invoices)}</div>
                        <div>AOV: {fmtGbp(r.avg_order_value, 2)} · KH: {fmtInt(r.unique_customers)}</div>
                      </div>
                    </div>
                  );
                }}
              />
              <Bar dataKey="gross_revenue" radius={[2, 2, 0, 0]} maxBarSize={32} isAnimationActive={false}>
                {monthly.map((row) => (
                  <Cell
                    key={row.year_month}
                    fill={row.year_month === summary.peak_month ? "#9B2226" : "#335C67"}
                  />
                ))}
              </Bar>
            </BarChart>
          </ResponsiveContainer>
        </div>
      </section>

      {/* Khu vực 2 cột phía dưới */}
      <section className="mt-10 grid grid-cols-1 gap-10 lg:grid-cols-12">
        {/* Cột trái: Top sản phẩm & Quốc gia */}
        <div className="lg:col-span-6 space-y-9">
          <div>
            <div className="mb-3 flex items-center justify-between gap-4 border-b border-ink/20 pb-2">
              <h2 className="font-serif text-[19px] font-semibold text-ink">
                Top sản phẩm doanh thu cao nhất
              </h2>
              <div className="flex items-center gap-1 text-[11.5px]">
                {([5, 10, 20] as const).map((n) => (
                  <button
                    key={n}
                    type="button"
                    onClick={() => setTopLimit(n)}
                    className={`rounded-[3px] px-2 py-0.5 tabular-nums transition-colors ${
                      topLimit === n
                        ? "bg-ink text-canvas font-medium"
                        : "text-muted hover:bg-surface hover:text-ink"
                    }`}
                  >
                    Top {n}
                  </button>
                ))}
              </div>
            </div>

            <div className="divide-y divide-hairline/70">
              {visibleProducts.map((p, idx) => {
                const pct = Math.max((p.total_revenue / maxProdRev) * 100, 2);
                return (
                  <div key={p.stock_code} className="py-2.5">
                    <div className="flex items-baseline justify-between gap-3 text-[12.5px]">
                      <div className="min-w-0 truncate">
                        <span className="mr-2 text-muted tabular-nums">#{idx + 1}</span>
                        <span className="mr-2 font-mono text-[12px] font-medium text-crimson">
                          {p.stock_code}
                        </span>
                        <span className="text-ink">{titleCaseWords(p.description)}</span>
                      </div>
                      <span className="shrink-0 font-medium text-ink tabular-nums">
                        {fmtGbp(p.total_revenue)}
                      </span>
                    </div>
                    <div className="mt-1.5 flex items-center gap-3">
                      <div className="h-[5px] flex-1 overflow-hidden rounded-[2px] bg-surface">
                        <div
                          className="h-full bg-teal"
                          style={{ width: `${pct}%`, backgroundColor: idx === 0 ? "#9B2226" : "#335C67" }}
                        />
                      </div>
                      <span className="w-[82px] shrink-0 text-right text-[11px] text-muted tabular-nums">
                        {fmtInt(p.invoice_count)} đơn
                      </span>
                    </div>
                  </div>
                );
              })}
            </div>
          </div>

          <div>
            <div className="mb-3 flex items-baseline justify-between border-b border-ink/20 pb-2">
              <h2 className="font-serif text-[19px] font-semibold text-ink">
                Phân bổ doanh thu theo quốc gia (Top 8)
              </h2>
              <span className="text-[11.5px] text-muted tabular-nums">
                {summary.country_count} quốc gia
              </span>
            </div>
            <table className="w-full text-[12.5px] tabular-nums">
              <thead>
                <tr className="border-b border-hairline bg-surface/75 text-[11.5px] font-medium text-muted">
                  <th className="py-2 pl-2 text-left">Quốc gia</th>
                  <th className="py-2 px-2 text-right">Đơn hoàn tất</th>
                  <th className="py-2 px-2 text-right">Doanh thu</th>
                  <th className="py-2 pr-2 text-right">Tỷ trọng</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-hairline/70">
                {countries.slice(0, 8).map((c) => (
                  <tr key={c.country} className="hover:bg-surface/45">
                    <td className="py-2 pl-2 font-medium text-ink">{c.country}</td>
                    <td className="py-2 px-2 text-right text-muted">{fmtInt(c.completed_invoices)}</td>
                    <td className="py-2 px-2 text-right text-ink">{fmtGbp(c.total_revenue)}</td>
                    <td className="py-2 pr-2 text-right font-medium text-ink">
                      {fmtDec(c.revenue_share_pct, 2)}%
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        {/* Cột phải: Biểu đồ vòng & bảng phân khúc RFM NTILE(4) */}
        <div className="lg:col-span-6">
          <div className="mb-3 flex items-baseline justify-between border-b border-ink/20 pb-2">
            <h2 className="font-serif text-[19px] font-semibold text-ink">
              Phân khúc khách hàng RFM — thuần SQL NTILE(4)
            </h2>
            <span className="text-[11.5px] text-muted tabular-nums">
              {fmtInt(summary.total_rfm_customers)} KH
            </span>
          </div>

          <div className="grid grid-cols-1 items-center gap-4 border-b border-hairline pb-6 sm:grid-cols-12">
            <div className="relative h-[220px] sm:col-span-6">
              <ResponsiveContainer width="100%" height="100%">
                <PieChart>
                  <Pie
                    data={rfm}
                    dataKey="share_of_revenue_pct"
                    nameKey="segment_name"
                    cx="50%"
                    cy="50%"
                    innerRadius={58}
                    outerRadius={88}
                    paddingAngle={1.5}
                    stroke="#FAF9F6"
                    strokeWidth={2}
                    isAnimationActive={false}
                  >
                    {rfm.map((seg, i) => (
                      <Cell key={seg.segment_id} fill={RFM_COLORS[i] ?? "#A8A29E"} />
                    ))}
                  </Pie>
                  <Tooltip
                    content={({ active, payload }) => {
                      if (!active || !payload?.length) return null;
                      const seg = payload[0].payload as BatchResponse["rfm_segments"][number];
                      return (
                        <div className="rounded-sm border border-hairline bg-canvas px-3 py-2 text-[12px] text-ink tabular-nums">
                          <div className="font-medium">{seg.segment_name}</div>
                          <div className="text-muted">
                            {fmtGbp(seg.total_revenue)} ({fmtDec(seg.share_of_revenue_pct, 2)}%)
                          </div>
                          <div className="text-muted">{fmtInt(seg.customer_count)} khách hàng</div>
                        </div>
                      );
                    }}
                  />
                </PieChart>
              </ResponsiveContainer>
              <div className="pointer-events-none absolute inset-0 flex flex-col items-center justify-center text-center">
                <span className="font-serif text-[20px] font-semibold leading-none text-crimson tabular-nums">
                  {fmtDec(summary.champions_revenue_share_pct, 1)}%
                </span>
                <span className="mt-1 text-[10.5px] text-muted">Champions</span>
              </div>
            </div>

            <div className="space-y-2.5 sm:col-span-6">
              {rfm.map((seg, i) => (
                <div key={seg.segment_id} className="flex items-center justify-between gap-2 text-[12.5px]">
                  <span className="inline-flex min-w-0 items-center gap-2">
                    <span
                      className="h-2.5 w-2.5 shrink-0 rounded-[2px]"
                      style={{ backgroundColor: RFM_COLORS[i] ?? "#A8A29E" }}
                    />
                    <span className="truncate text-ink">{seg.segment_name}</span>
                  </span>
                  <span className="shrink-0 font-medium text-ink tabular-nums">
                    {fmtDec(seg.share_of_revenue_pct, 2)}%
                  </span>
                </div>
              ))}
            </div>
          </div>

          <div className="mt-5 overflow-x-auto">
            <table className="w-full text-[12.5px] tabular-nums">
              <thead>
                <tr className="border-b border-hairline bg-surface/75 text-[11.5px] font-medium text-muted">
                  <th className="py-2 pl-2 text-left">Phân khúc</th>
                  <th className="py-2 px-2 text-right">Số KH</th>
                  <th className="py-2 px-2 text-right">Recency</th>
                  <th className="py-2 px-2 text-right">Freq.</th>
                  <th className="py-2 px-2 text-right">Doanh thu</th>
                  <th className="py-2 pr-2 text-right">Tỷ trọng</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-hairline/75">
                {rfm.map((seg, i) => (
                  <tr key={seg.segment_id} className="hover:bg-surface/45">
                    <td className="py-2.5 pl-2 font-medium text-ink">
                      <span
                        className="mr-2 inline-block h-2 w-2 rounded-[2px]"
                        style={{ backgroundColor: RFM_COLORS[i] ?? "#A8A29E" }}
                      />
                      {seg.segment_name}
                    </td>
                    <td className="py-2.5 px-2 text-right text-ink">{fmtInt(seg.customer_count)}</td>
                    <td className="py-2.5 px-2 text-right text-muted">{fmtDec(seg.avg_recency_days, 1)}d</td>
                    <td className="py-2.5 px-2 text-right text-muted">{fmtDec(seg.avg_frequency_orders, 1)}</td>
                    <td className="py-2.5 px-2 text-right text-ink">{fmtGbp(seg.total_revenue)}</td>
                    <td className="py-2.5 pr-2 text-right font-medium text-ink">
                      {fmtDec(seg.share_of_revenue_pct, 2)}%
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            <p className="mt-3 text-[12px] leading-relaxed text-muted">
              Thay vì phân cụm K-Means hộp đen khó giải thích, hệ thống dùng 3 hàm cửa sổ{" "}
              <span className="font-mono text-[11.5px] text-ink">NTILE(4)</span> trong thuần Spark SQL
              trên Recency, Frequency và Monetary để gán điểm 3–12 minh bạch và tái lập tuyệt đối.
            </p>
          </div>
        </div>
      </section>
    </div>
  );
}
