import { useEffect, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  LabelList,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { api } from "../lib/api";
import { fmtDec, fmtGbp, fmtInt } from "../lib/format";
import type { OverviewResponse } from "../types/api";

const TIER_COLORS = ["#A8A29E", "#335C67", "#2D6A4F"];

const PIPELINE_STAGES = [
  { step: "1", name: "Raw CSV", detail: "UCI Online Retail II · 88.63 MB" },
  { step: "2", name: "Parquet 3 tầng", detail: "Veracity 6 bước · Hive year=/month=/" },
  { step: "3A", name: "Spark SQL Batch", detail: "Doanh thu, Top 20, NTILE(4) RFM" },
  { step: "3B", name: "Đồ thị & Weighted PR", detail: "CSR/Spark parity · LPA · Motif 2 bước" },
  { step: "4", name: "SQLite 3 + FastAPI", detail: "14 bảng chỉ-đọc · React offline" },
];

export default function OverviewTab() {
  const [data, setData] = useState<OverviewResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    api
      .overview(controller.signal)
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
        Không thể tải dữ liệu tổng quan: {error}
      </div>
    );
  }
  if (!data) {
    return <div className="py-16 text-[14px] text-muted">Đang đọc bảng tổng quan từ SQLite 3...</div>;
  }

  const { kpis, data_quality_report: dq, storage_comparison: sc } = data;
  const chartData = sc.map((row) => ({
    name: row.storage_layer
      .replace(/^\d+\.\s*/, "")
      .replace(" Layer", "")
      .replace("Partitioned Parquet", "Hive Parquet")
      .replace("Refined Parquet", "Refined Parquet"),
    sizeMb: Number(row.total_size_mb.toFixed(2)),
    ratio: row.compression_ratio,
    fileCount: row.file_count,
    label: `${row.total_size_mb.toFixed(2)} MB (${row.compression_ratio.toFixed(2)}x)`,
    fullLayer: row.storage_layer,
    strategy: row.partition_strategy,
    rows: row.row_count,
  }));

  const kpiItems = [
    {
      label: "Dòng giao dịch thô",
      value: fmtInt(kpis.raw_rows),
      sub: `${fmtInt(kpis.completed_invoices + kpis.cancelled_invoices)} hóa đơn sau lọc (12/2009–12/2011)`,
    },
    {
      label: "Dòng sạch sau Veracity",
      value: fmtInt(kpis.clean_rows),
      sub: `Giữ ${fmtDec((kpis.clean_rows / Math.max(kpis.raw_rows, 1)) * 100, 1)}% sau 6 bước lọc & gộp`,
    },
    {
      label: "Sản phẩm hợp lệ |V|",
      value: fmtInt(kpis.sku_count),
      sub: `${fmtInt(kpis.lpa_clusters)} cụm LPA · ${fmtInt(kpis.motif_count)} gợi ý Motif`,
    },
    {
      label: "Doanh thu Completed",
      value: fmtGbp(kpis.total_revenue),
      sub: `${fmtInt(kpis.completed_invoices)} đơn hoàn tất · ${fmtInt(kpis.cancelled_invoices)} đơn hủy`,
    },
    {
      label: "Tỷ lệ nén Refined / Hive",
      value: `${fmtDec(kpis.refined_ratio, 2)}x / ${fmtDec(kpis.partitioned_ratio, 2)}x`,
      sub: `${fmtDec(kpis.refined_size_mb, 2)} MB / ${fmtDec(kpis.partitioned_size_mb, 2)} MB (Snappy)`,
    },
  ];

  return (
    <div>
      {/* Phần mở đầu tổng quan */}
      <section className="border-b border-hairline pb-6">
        <h1 className="font-serif text-[28px] font-semibold leading-tight tracking-tight text-ink sm:text-[32px]">
          Kiến trúc Lakehouse 3 tầng &amp; làm sạch dữ liệu
        </h1>
        <p className="mt-2.5 max-w-[78ch] text-[15px] leading-relaxed text-muted">
          Từ {fmtInt(kpis.raw_rows)} giao dịch thô UCI Online Retail II, quy trình Veracity 6 bước giữ lại{" "}
          {fmtInt(kpis.clean_rows)} dòng sạch và nén còn {fmtDec(kpis.partitioned_size_mb, 2)} MB Parquet
          phân vùng theo tháng.
        </p>
      </section>

      {/* Dải 5 chỉ số KPI phân tách bằng đường kẻ mảnh dọc */}
      <section
        aria-label="Chỉ số tổng quan"
        className="grid grid-cols-2 border-b border-hairline py-6 md:grid-cols-5"
      >
        {kpiItems.map((item, idx) => (
          <div
            key={item.label}
            className={`px-0 py-2 md:px-5 ${
              idx === 0 ? "md:pl-0" : "md:border-l md:border-hairline"
            } ${idx === kpiItems.length - 1 ? "col-span-2 md:col-span-1 md:pr-0" : ""}`}
          >
            <div className="text-[12px] text-muted">{item.label}</div>
            <div className="mt-1 font-serif text-[24px] font-semibold leading-none tracking-tight text-ink tabular-nums sm:text-[26px]">
              {item.value}
            </div>
            <div className="mt-2 text-[11.5px] leading-snug text-muted/90 tabular-nums">
              {item.sub}
            </div>
          </div>
        ))}
      </section>

      {/* Bố cục 2 cột: Bảng kiểm toán Veracity & biểu đồ lưu trữ 3 tầng */}
      <section className="mt-9 grid grid-cols-1 gap-10 lg:grid-cols-12">
        {/* Cột trái: Bảng 6 bước làm sạch Veracity */}
        <div className="lg:col-span-7">
          <div className="mb-3 flex items-baseline justify-between gap-4 border-b border-ink/20 pb-2">
            <h2 className="font-serif text-[19px] font-semibold text-ink">
              Báo cáo kiểm toán 6 bước Veracity
            </h2>
            <span className="text-[11.5px] text-muted tabular-nums">
              Bảng <span className="font-mono">data_quality_report</span>
            </span>
          </div>

          <div className="overflow-x-auto">
            <table className="w-full border-collapse text-left text-[13px]">
              <thead>
                <tr className="border-b border-hairline bg-surface/75 text-[12px] font-medium text-muted">
                  <th className="py-2.5 pl-2.5 pr-2 text-center w-10">B</th>
                  <th className="py-2.5 px-2">Hạng mục kiểm tra &amp; xử lý</th>
                  <th className="py-2.5 px-2 text-right whitespace-nowrap">Ảnh hưởng</th>
                  <th className="py-2.5 px-2 text-right whitespace-nowrap">Còn lại</th>
                  <th className="py-2.5 pl-2 pr-2.5 text-right whitespace-nowrap">Tỷ lệ</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-hairline/75">
                {dq.map((row) => (
                  <tr key={row.step_order} className="align-top transition-colors hover:bg-surface/45">
                    <td className="py-3 pl-2.5 pr-2 text-center font-medium text-crimson tabular-nums">
                      {row.step_order}
                    </td>
                    <td className="py-3 px-2">
                      <div className="font-medium text-ink">{row.check_name}</div>
                      <div className="mt-0.5 text-[11.5px] leading-snug text-muted">
                        {row.resolution_method}
                      </div>
                    </td>
                    <td className="py-3 px-2 text-right tabular-nums text-ink whitespace-nowrap">
                      {fmtInt(row.affected_records)}
                    </td>
                    <td className="py-3 px-2 text-right font-medium tabular-nums text-ink whitespace-nowrap">
                      {fmtInt(row.retained_records)}
                    </td>
                    <td className="py-3 pl-2 pr-2.5 text-right tabular-nums text-muted whitespace-nowrap">
                      {fmtDec(row.rate_pct, 3)}%
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        {/* Cột phải: Biểu đồ dung lượng 3 tầng Parquet */}
        <div className="lg:col-span-5">
          <div className="mb-3 flex items-baseline justify-between gap-4 border-b border-ink/20 pb-2">
            <h2 className="font-serif text-[19px] font-semibold text-ink">
              Dung lượng lưu trữ 3 tầng (MB)
            </h2>
            <span className="text-[11.5px] text-muted">Codec: Snappy</span>
          </div>

          <div className="h-[290px] w-full pt-2">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={chartData}
                margin={{ top: 28, right: 14, left: -6, bottom: 8 }}
                barCategoryGap="26%"
              >
                <CartesianGrid vertical={false} stroke="#E4DDD2" strokeDasharray="3 3" />
                <XAxis
                  dataKey="name"
                  axisLine={{ stroke: "#D6CFC2" }}
                  tickLine={false}
                  tick={{ fill: "#1C1917", fontSize: 12 }}
                />
                <YAxis
                  axisLine={false}
                  tickLine={false}
                  domain={[0, 100]}
                  ticks={[0, 25, 50, 75, 100]}
                  tick={{ fill: "#57534E", fontSize: 11.5 }}
                  tickFormatter={(v: number) => `${v}`}
                />
                <Tooltip
                  cursor={{ fill: "rgba(242, 239, 233, 0.7)" }}
                  content={({ active, payload }) => {
                    if (!active || !payload?.length) return null;
                    const p = payload[0].payload as (typeof chartData)[number];
                    return (
                      <div className="rounded-sm border border-hairline bg-canvas px-3 py-2 text-[12px] text-ink">
                        <div className="font-medium">{p.fullLayer}</div>
                        <div className="mt-1 space-y-0.5 text-muted tabular-nums">
                          <div>Dung lượng: <span className="text-ink font-medium">{p.sizeMb.toFixed(2)} MB</span> ({p.ratio.toFixed(2)}x)</div>
                          <div>Số dòng: {fmtInt(p.rows)} · {p.fileCount} tệp</div>
                          <div>Phân vùng: {p.strategy}</div>
                        </div>
                      </div>
                    );
                  }}
                />
                <Bar dataKey="sizeMb" radius={[3, 3, 0, 0]} maxBarSize={68} isAnimationActive={false}>
                  {chartData.map((_, i) => (
                    <Cell key={i} fill={TIER_COLORS[i] ?? "#335C67"} />
                  ))}
                  <LabelList
                    dataKey="label"
                    position="top"
                    content={({ x, y, width, value }) => {
                      if (x == null || y == null || width == null || !value) return null;
                      return (
                        <text
                          x={Number(x) + Number(width) / 2}
                          y={Number(y) - 9}
                          textAnchor="middle"
                          fill="#1C1917"
                          fontSize={10.5}
                          fontWeight={500}
                          className="tabular-nums"
                        >
                          {String(value)}
                        </text>
                      );
                    }}
                  />
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>

          <div className="mt-3 border-t border-hairline pt-3">
            <table className="w-full text-[12px] tabular-nums">
              <tbody className="divide-y divide-hairline/65">
                {sc.map((row) => (
                  <tr key={row.storage_layer}>
                    <td className="py-1.5 pr-2 text-ink font-medium">{row.storage_layer}</td>
                    <td className="py-1.5 px-2 text-muted">{row.file_count} tệp</td>
                    <td className="py-1.5 pl-2 text-right font-medium text-ink">
                      {row.total_size_mb.toFixed(2)} MB
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            <p className="mt-3 text-[12px] leading-relaxed text-muted">
              Tầng Hive phân vùng tăng nhẹ{" "}
              <span className="text-ink font-medium tabular-nums">
                +{kpis.partition_overhead_mb.toFixed(2)} MB
              </span>{" "}
              so với tệp Parquet đơn do lặp lại phần header/footer metadata ở 25 thư mục tháng — đổi lại,
              Partition Pruning chỉ mở đúng phân vùng được truy vấn và giảm tới 99.91% I/O đĩa.
            </p>
          </div>
        </div>
      </section>

      {/* Dải sơ đồ ngang tóm tắt luồng xử lý 5 tầng */}
      <section className="mt-12 border-t border-hairline pt-6">
        <h2 className="font-serif text-[17px] font-semibold text-ink">
          Luồng xử lý 5 tầng của hệ thống
        </h2>
        <div className="mt-4 grid grid-cols-1 divide-y divide-hairline border-y border-hairline sm:grid-cols-5 sm:divide-x sm:divide-y-0">
          {PIPELINE_STAGES.map((stage) => (
            <div key={stage.step} className="px-0 py-3 sm:px-4 sm:first:pl-0 sm:last:pr-0">
              <div className="text-[11px] font-semibold text-crimson tabular-nums">
                Tầng {stage.step}
              </div>
              <div className="mt-0.5 text-[13.5px] font-medium text-ink">{stage.name}</div>
              <div className="mt-0.5 text-[11.5px] leading-snug text-muted">{stage.detail}</div>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}
