import { useEffect, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { api } from "../lib/api";
import { fmtDec, fmtInt } from "../lib/format";
import type { BenchmarksResponse } from "../types/api";

export default function BenchmarksTab() {
  const [data, setData] = useState<BenchmarksResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [sqlMetric, setSqlMetric] = useState<"time" | "io">("time");

  useEffect(() => {
    const controller = new AbortController();
    api
      .benchmarks(controller.signal)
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
        Không thể tải kết quả benchmark: {error}
      </div>
    );
  }
  if (!data) {
    return <div className="py-16 text-[14px] text-muted">Đang đọc 3 bảng thực nghiệm benchmark...</div>;
  }

  // Nhóm kết quả SQL Storage Benchmark theo từng truy vấn Q1..Q4
  const qIds = Array.from(new Set(data.sql_storage.map((r) => r.query_id)));
  const sqlGrouped = qIds.map((qid) => {
    const rows = data.sql_storage.filter((r) => r.query_id === qid);
    const csv = rows.find((r) => r.storage_architecture.includes("CSV"));
    const unpart = rows.find((r) => r.storage_architecture.includes("Unpartitioned"));
    const part = rows.find((r) => r.storage_architecture.includes("Partitioned") && !r.storage_architecture.includes("Unpartitioned"));
    return {
      query_id: qid,
      short: qid.split("_")[0],
      csv: sqlMetric === "time" ? csv?.execution_time_sec ?? 0 : csv?.bytes_read_mb ?? 0,
      unpart: sqlMetric === "time" ? unpart?.execution_time_sec ?? 0 : unpart?.bytes_read_mb ?? 0,
      part: sqlMetric === "time" ? part?.execution_time_sec ?? 0 : part?.bytes_read_mb ?? 0,
      csvTime: csv?.execution_time_sec ?? 0,
      partTime: part?.execution_time_sec ?? 0,
      csvMb: csv?.bytes_read_mb ?? 0,
      partMb: part?.bytes_read_mb ?? 0,
      speedup: part?.speedup_vs_csv ?? 0,
      ioRed: part?.io_reduction_pct ?? 0,
    };
  });

  const bestSpeedup = Math.max(...sqlGrouped.map((q) => q.speedup), 0);
  const bestIoRed = Math.max(...sqlGrouped.map((q) => q.ioRed), 0);

  // Chuẩn hóa nhãn ngắn cho biểu đồ cột chồng Spark Tuning
  const sparkData = data.spark_tuning.map((r) => ({
    ...r,
    shortLabel:
      r.partitions === 4
        ? "4p Uncached"
        : r.partitions === 8
        ? "8p Cached (Tối ưu)"
        : `${r.partitions}p Over-part.`,
  }));

  const uncachedRow = data.spark_tuning.find((r) => r.cache_enabled === 0);
  const optimalRow = data.spark_tuning.find((r) => r.partitions === 8 && r.cache_enabled === 1);
  const tuneSpeedup =
    uncachedRow && optimalRow && optimalRow.total_time_sec > 0
      ? uncachedRow.total_time_sec / optimalRow.total_time_sec
      : 0;

  // Ghép cặp Python CSR và PySpark theo từng mốc quy mô 250K -> 1.07M -> 3.0M
  const scaleTargets = Array.from(new Set(data.scaling.map((r) => r.target_rows))).sort((a, b) => a - b);
  const scalingPaired = scaleTargets.map((target) => {
    const py = data.scaling.find((r) => r.target_rows === target && r.engine_name.includes("Python"));
    const sp = data.scaling.find((r) => r.target_rows === target && r.engine_name.includes("PySpark"));
    return {
      target_rows: target,
      label: py?.scale_label.replace(" (UCI Raw)", "") ?? sp?.scale_label ?? String(target),
      pyTime: py?.total_time_sec ?? 0,
      spTime: sp?.total_time_sec ?? 0,
      pyGrowth: py?.growth_vs_250k ?? 0,
      spGrowth: sp?.growth_vs_250k ?? 0,
      idealLinear: scaleTargets[0] > 0 ? Number((target / scaleTargets[0]).toFixed(2)) : 1,
      pyRam: py?.peak_ram_mb ?? 0,
      spRam: sp?.peak_ram_mb ?? 0,
    };
  });

  const lastScale = scalingPaired[scalingPaired.length - 1];
  const slopeRatio =
    lastScale && lastScale.spGrowth > 0 ? lastScale.pyGrowth / lastScale.spGrowth : 0;

  return (
    <div>
      {/* Phần mở đầu */}
      <section className="border-b border-hairline pb-6">
        <h1 className="font-serif text-[28px] font-semibold leading-tight tracking-tight text-ink sm:text-[32px]">
          Đánh giá hiệu năng lưu trữ, Spark tuning &amp; mở rộng quy mô
        </h1>
        <p className="mt-2.5 max-w-[84ch] text-[15px] leading-relaxed text-muted">
          Parquet phân vùng nhanh hơn CSV tới {fmtDec(bestSpeedup, 2)}x và giảm {fmtDec(bestIoRed, 2)}%
          I/O; cache 8 partitions rút ngắn xử lý đồ thị {fmtDec(tuneSpeedup, 2)}x; ở quy mô{" "}
          {lastScale?.label ?? "3.0M"} dòng, độ dốc tăng thời gian PySpark thấp hơn Python{" "}
          {fmtDec(slopeRatio, 2)} lần.
        </p>
      </section>

      {/* Hàng 2 cột trên: 1. Lưu trữ SQL & 2. Tinh chỉnh Spark */}
      <section className="mt-8 grid grid-cols-1 gap-10 lg:grid-cols-2">
        {/* 1. Benchmark lưu trữ SQL */}
        <div>
          <div className="mb-3 flex flex-wrap items-center justify-between gap-3 border-b border-ink/20 pb-2">
            <h2 className="font-serif text-[19px] font-semibold text-ink">
              1. Lưu trữ SQL (Raw CSV vs Parquet)
            </h2>
            <div className="flex items-center gap-1 text-[11.5px]">
              <button
                type="button"
                onClick={() => setSqlMetric("time")}
                className={`rounded-[3px] px-2 py-0.5 transition-colors ${
                  sqlMetric === "time"
                    ? "bg-ink text-canvas font-medium"
                    : "text-muted hover:bg-surface hover:text-ink"
                }`}
              >
                Thời gian (s)
              </button>
              <button
                type="button"
                onClick={() => setSqlMetric("io")}
                className={`rounded-[3px] px-2 py-0.5 transition-colors ${
                  sqlMetric === "io"
                    ? "bg-ink text-canvas font-medium"
                    : "text-muted hover:bg-surface hover:text-ink"
                }`}
              >
                I/O đọc (MB)
              </button>
            </div>
          </div>

          <div className="h-[260px] w-full pt-1">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={sqlGrouped} margin={{ top: 10, right: 8, left: -8, bottom: 4 }}>
                <CartesianGrid vertical={false} stroke="#E4DDD2" strokeDasharray="3 3" />
                <XAxis
                  dataKey="short"
                  axisLine={{ stroke: "#D6CFC2" }}
                  tickLine={false}
                  tick={{ fill: "#1C1917", fontSize: 12 }}
                />
                <YAxis
                  scale="log"
                  domain={sqlMetric === "time" ? [0.001, 2] : [0.02, 200]}
                  allowDataOverflow
                  axisLine={false}
                  tickLine={false}
                  tick={{ fill: "#57534E", fontSize: 10.5 }}
                  tickFormatter={(v: number) =>
                    sqlMetric === "time" ? `${v}s` : `${v} MB`
                  }
                />
                <Tooltip
                  cursor={{ fill: "rgba(242, 239, 233, 0.72)" }}
                  content={({ active, payload }) => {
                    if (!active || !payload?.length) return null;
                    const q = payload[0].payload as (typeof sqlGrouped)[number];
                    return (
                      <div className="rounded-sm border border-hairline bg-canvas px-3 py-2 text-[12px] tabular-nums">
                        <div className="font-medium text-ink">{q.query_id}</div>
                        <div className="mt-1 space-y-0.5 text-muted">
                          <div>CSV: {q.csvTime.toFixed(4)}s · {q.csvMb.toFixed(3)} MB</div>
                          <div>Hive Parquet: <span className="font-medium text-moss">{q.partTime.toFixed(4)}s · {q.partMb.toFixed(3)} MB</span></div>
                          <div>Tăng tốc: <span className="text-ink font-medium">{q.speedup.toFixed(2)}x</span> · Giảm I/O: {q.ioRed.toFixed(2)}%</div>
                        </div>
                      </div>
                    );
                  }}
                />
                <Legend wrapperStyle={{ fontSize: 11.5 }} />
                <Bar dataKey="csv" name="Raw CSV" fill="#A8A29E" radius={[2, 2, 0, 0]} isAnimationActive={false} />
                <Bar dataKey="unpart" name="Unpart. Parquet" fill="#335C67" radius={[2, 2, 0, 0]} isAnimationActive={false} />
                <Bar dataKey="part" name="Hive Parquet" fill="#2D6A4F" radius={[2, 2, 0, 0]} isAnimationActive={false} />
              </BarChart>
            </ResponsiveContainer>
          </div>

          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-[12px] tabular-nums">
              <thead>
                <tr className="border-b border-hairline bg-surface/75 text-[11px] font-medium text-muted">
                  <th className="py-1.5 pl-1.5 text-left">Truy vấn</th>
                  <th className="py-1.5 px-1.5 text-right">CSV</th>
                  <th className="py-1.5 px-1.5 text-right">Hive Parquet</th>
                  <th className="py-1.5 px-1.5 text-right">Tăng tốc</th>
                  <th className="py-1.5 pr-1.5 text-right">Giảm I/O</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-hairline/70">
                {sqlGrouped.map((q) => (
                  <tr key={q.query_id}>
                    <td className="py-2 pl-1.5 font-mono text-[11.5px] text-ink">{q.query_id}</td>
                    <td className="py-2 px-1.5 text-right text-muted">{q.csvTime.toFixed(4)}s</td>
                    <td className="py-2 px-1.5 text-right text-ink">{q.partTime.toFixed(4)}s</td>
                    <td className="py-2 px-1.5 text-right font-medium text-moss">{q.speedup.toFixed(2)}x</td>
                    <td className="py-2 pr-1.5 text-right text-ink">{q.ioRed.toFixed(2)}%</td>
                  </tr>
                ))}
              </tbody>
            </table>
            <p className="mt-2 text-[11.5px] text-muted">
              Trục tung dùng thang log để nhìn rõ độ chênh lệch hai đến ba bậc độ lớn giữa Raw CSV và Hive Parquet.
            </p>
          </div>
        </div>

        {/* 2. Benchmark tinh chỉnh Spark */}
        <div>
          <div className="mb-3 flex items-baseline justify-between gap-3 border-b border-ink/20 pb-2">
            <h2 className="font-serif text-[19px] font-semibold text-ink">
              2. Tinh chỉnh Spark ({fmtInt(data.spark_tuning[0]?.num_transactions)} dòng)
            </h2>
            <span className="text-[11.5px] text-muted tabular-nums">
              5 pha xử lý đồ thị
            </span>
          </div>

          <div className="h-[260px] w-full pt-1">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={sparkData} margin={{ top: 10, right: 10, left: -8, bottom: 4 }}>
                <CartesianGrid vertical={false} stroke="#E4DDD2" strokeDasharray="3 3" />
                <XAxis
                  dataKey="shortLabel"
                  axisLine={{ stroke: "#D6CFC2" }}
                  tickLine={false}
                  tick={{ fill: "#1C1917", fontSize: 11.5 }}
                />
                <YAxis
                  axisLine={false}
                  tickLine={false}
                  tick={{ fill: "#57534E", fontSize: 11.5 }}
                  tickFormatter={(v: number) => `${v}s`}
                />
                <Tooltip
                  cursor={{ fill: "rgba(242, 239, 233, 0.72)" }}
                  content={({ active, payload }) => {
                    if (!active || !payload?.length) return null;
                    const r = payload[0].payload as (typeof sparkData)[number];
                    return (
                      <div className="rounded-sm border border-hairline bg-canvas px-3 py-2 text-[12px] tabular-nums">
                        <div className="font-medium text-ink">{r.engine_config}</div>
                        <div className="mt-1 space-y-0.5 text-muted">
                          <div>Build: {r.graph_build_sec.toFixed(2)}s · GF PR: {r.gf_pagerank_sec.toFixed(2)}s</div>
                          <div>Weighted PR: {r.weighted_pagerank_sec.toFixed(2)}s · LPA: {r.lpa_sec.toFixed(2)}s</div>
                          <div>Motif 2-hop: {r.motif_sec.toFixed(2)}s</div>
                          <div className="text-ink font-medium">Tổng: {r.total_time_sec.toFixed(2)}s</div>
                        </div>
                      </div>
                    );
                  }}
                />
                <Legend wrapperStyle={{ fontSize: 11 }} />
                <Bar dataKey="graph_build_sec" stackId="a" name="Build" fill="#1C1917" />
                <Bar dataKey="gf_pagerank_sec" stackId="a" name="GF PR" fill="#335C67" />
                <Bar dataKey="weighted_pagerank_sec" stackId="a" name="Weighted PR" fill="#9B2226" />
                <Bar dataKey="lpa_sec" stackId="a" name="LPA" fill="#B07D3B" />
                <Bar dataKey="motif_sec" stackId="a" name="Motif 2-hop" fill="#2D6A4F" radius={[2, 2, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>

          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-[12px] tabular-nums">
              <thead>
                <tr className="border-b border-hairline bg-surface/75 text-[11px] font-medium text-muted">
                  <th className="py-1.5 pl-1.5 text-left">Cấu hình</th>
                  <th className="py-1.5 px-1.5 text-right">Build</th>
                  <th className="py-1.5 px-1.5 text-right">W-PR</th>
                  <th className="py-1.5 px-1.5 text-right">Motif</th>
                  <th className="py-1.5 pr-1.5 text-right">Tổng (s)</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-hairline/70">
                {sparkData.map((r) => (
                  <tr key={r.engine_config}>
                    <td className="py-2 pl-1.5 font-medium text-ink">{r.shortLabel}</td>
                    <td className="py-2 px-1.5 text-right text-muted">{r.graph_build_sec.toFixed(2)}s</td>
                    <td className="py-2 px-1.5 text-right text-muted">{r.weighted_pagerank_sec.toFixed(2)}s</td>
                    <td className="py-2 px-1.5 text-right text-muted">{r.motif_sec.toFixed(2)}s</td>
                    <td className={`py-2 pr-1.5 text-right font-medium ${r.partitions === 8 && r.cache_enabled ? "text-moss" : "text-ink"}`}>
                      {r.total_time_sec.toFixed(2)}s
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            <p className="mt-2 text-[11.5px] text-muted">
              Bật <span className="font-mono text-ink">MEMORY_AND_DISK</span> ở 8 partitions giảm Motif từ 99.33s xuống 5.08s; chia quá nhỏ lên 32 partitions làm tăng chi phí lập lịch task.
            </p>
          </div>
        </div>
      </section>

      {/* 3. Đường cong mở rộng quy mô 250K -> 1.07M -> 3.0M */}
      <section className="mt-12 border-t border-hairline pt-7">
        <div className="mb-4 flex flex-wrap items-baseline justify-between gap-4 border-b border-ink/20 pb-2">
          <h2 className="font-serif text-[20px] font-semibold text-ink">
            3. Đường cong mở rộng quy mô (250K → 1.07M → 3.0M dòng)
          </h2>
          <span className="text-[12px] text-muted">
            Quy mô tăng 12x · Python (Pandas + CSR) vs PySpark (8p + Cache)
          </span>
        </div>

        <div className="grid grid-cols-1 gap-8 lg:grid-cols-2">
          {/* Cột trái: Thời gian thực thi tuyệt đối (giây) */}
          <div>
            <div className="mb-2 text-[12.5px] font-medium text-ink">
              Thời gian thực thi tuyệt đối (giây)
            </div>
            <div className="h-[250px] w-full">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={scalingPaired} margin={{ top: 10, right: 16, left: -8, bottom: 4 }}>
                  <CartesianGrid stroke="#E4DDD2" strokeDasharray="3 3" />
                  <XAxis dataKey="label" axisLine={{ stroke: "#D6CFC2" }} tickLine={false} tick={{ fill: "#1C1917", fontSize: 12 }} />
                  <YAxis axisLine={false} tickLine={false} tick={{ fill: "#57534E", fontSize: 11.5 }} tickFormatter={(v: number) => `${v}s`} />
                  <Tooltip
                    content={({ active, payload }) => {
                      if (!active || !payload?.length) return null;
                      const s = payload[0].payload as (typeof scalingPaired)[number];
                      return (
                        <div className="rounded-sm border border-hairline bg-canvas px-3 py-2 text-[12px] tabular-nums">
                          <div className="font-medium text-ink">{s.label} dòng</div>
                          <div className="text-teal">Python CSR: {s.pyTime.toFixed(2)}s (RAM {fmtInt(s.pyRam)} MB)</div>
                          <div className="text-crimson">PySpark 8p: {s.spTime.toFixed(2)}s</div>
                        </div>
                      );
                    }}
                  />
                  <Legend wrapperStyle={{ fontSize: 11.5 }} />
                  <Line type="monotone" dataKey="spTime" name="PySpark (8p + Cache)" stroke="#9B2226" strokeWidth={2.2} dot={{ r: 4 }} />
                  <Line type="monotone" dataKey="pyTime" name="Python (Pandas + CSR)" stroke="#335C67" strokeWidth={2.2} dot={{ r: 4 }} />
                </LineChart>
              </ResponsiveContainer>
            </div>
          </div>

          {/* Cột phải: Hệ số tăng trưởng chuẩn hóa so với mốc 250K */}
          <div>
            <div className="mb-2 text-[12.5px] font-medium text-ink">
              Hệ số tăng trưởng chuẩn hóa so với mốc 250K
            </div>
            <div className="h-[250px] w-full">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={scalingPaired} margin={{ top: 10, right: 16, left: -8, bottom: 4 }}>
                  <CartesianGrid stroke="#E4DDD2" strokeDasharray="3 3" />
                  <XAxis dataKey="label" axisLine={{ stroke: "#D6CFC2" }} tickLine={false} tick={{ fill: "#1C1917", fontSize: 12 }} />
                  <YAxis axisLine={false} tickLine={false} domain={[0, 12]} ticks={[0, 3, 6, 9, 12]} tick={{ fill: "#57534E", fontSize: 11.5 }} tickFormatter={(v: number) => `${v}x`} />
                  <Tooltip
                    content={({ active, payload }) => {
                      if (!active || !payload?.length) return null;
                      const s = payload[0].payload as (typeof scalingPaired)[number];
                      return (
                        <div className="rounded-sm border border-hairline bg-canvas px-3 py-2 text-[12px] tabular-nums">
                          <div className="font-medium text-ink">{s.label} dòng</div>
                          <div className="text-teal">Python: {s.pyGrowth.toFixed(2)}x</div>
                          <div className="text-crimson">PySpark: {s.spGrowth.toFixed(2)}x</div>
                          <div className="text-muted">Tuyến tính lý tưởng: {s.idealLinear.toFixed(2)}x</div>
                        </div>
                      );
                    }}
                  />
                  <Legend wrapperStyle={{ fontSize: 11.5 }} />
                  <Line type="monotone" dataKey="idealLinear" name={`Tuyến tính (${fmtDec(lastScale?.idealLinear ?? 12, 0)}x)`} stroke="#A8A29E" strokeWidth={1.3} strokeDasharray="4 4" dot={false} />
                  <Line type="monotone" dataKey="pyGrowth" name={`Python CSR (${fmtDec(lastScale?.pyGrowth ?? 0, 2)}x)`} stroke="#335C67" strokeWidth={2.2} dot={{ r: 4 }} />
                  <Line type="monotone" dataKey="spGrowth" name={`PySpark 8p (${fmtDec(lastScale?.spGrowth ?? 0, 2)}x)`} stroke="#9B2226" strokeWidth={2.2} dot={{ r: 4 }} />
                </LineChart>
              </ResponsiveContainer>
            </div>
          </div>
        </div>

        {/* Bảng số liệu Scaling đầy đủ kèm ghi chú đo đạc trung thực */}
        <div className="mt-5 overflow-x-auto">
          <table className="w-full text-[12.5px] tabular-nums">
            <thead>
              <tr className="border-b border-hairline bg-surface/75 text-[11.5px] font-medium text-muted">
                <th className="py-2 pl-2 text-left">Mốc</th>
                <th className="py-2 px-2 text-left">Engine</th>
                <th className="py-2 px-2 text-right">Dòng sạch</th>
                <th className="py-2 px-2 text-right">Số giỏ</th>
                <th className="py-2 px-2 text-right">Build (s)</th>
                <th className="py-2 px-2 text-right">PR (s)</th>
                <th className="py-2 px-2 text-right">Tổng (s)</th>
                <th className="py-2 px-2 text-right">RAM* (MB)</th>
                <th className="py-2 pr-2 text-right">Hệ số</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-hairline/70">
              {data.scaling.map((row) => (
                <tr key={`${row.target_rows}-${row.engine_name}`} className="hover:bg-surface/45">
                  <td className="py-2 pl-2 font-medium text-ink">{row.scale_label}</td>
                  <td className="py-2 px-2 text-ink">{row.engine_name}</td>
                  <td className="py-2 px-2 text-right text-muted">{fmtInt(row.clean_completed_rows)}</td>
                  <td className="py-2 px-2 text-right text-muted">{fmtInt(row.num_baskets)}</td>
                  <td className="py-2 px-2 text-right text-muted">{row.etl_and_build_sec.toFixed(4)}</td>
                  <td className="py-2 px-2 text-right text-muted">{row.pagerank_sec.toFixed(4)}</td>
                  <td className="py-2 px-2 text-right font-medium text-ink">{row.total_time_sec.toFixed(4)}</td>
                  <td className="py-2 px-2 text-right text-muted">
                    {fmtDec(row.peak_ram_mb, 2)}{row.engine_name.includes("PySpark") ? "*" : ""}
                  </td>
                  <td className={`py-2 pr-2 text-right font-medium ${row.engine_name.includes("PySpark") ? "text-crimson" : "text-teal"}`}>
                    {row.growth_vs_250k.toFixed(2)}x
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        <p className="mt-3 max-w-[100ch] text-[12px] leading-relaxed text-muted">
          *Ghi chú đo đạc trung thực: <span className="font-mono text-ink">psutil</span> ghi nhận RSS của tiến trình Python Driver
          (khoảng 75–79 MB ở PySpark do dữ liệu nằm trong tiến trình JVM Executor riêng biệt; toàn bộ bảng Pandas/CSR nằm
          trực tiếp trong tiến trình Python tăng từ 697 MB lên 2,119 MB). Dưới 3 triệu dòng vừa RAM 1 máy 16 GB, Python CSR
          nhanh hơn về thời gian tuyệt đối vì không có chi phí khởi tạo kế hoạch Spark và shuffle JVM; ưu thế của PySpark
          nằm ở độ dốc tăng trưởng thấp hơn ({fmtDec(lastScale?.spGrowth ?? 3.98, 2)}x so với{" "}
          {fmtDec(lastScale?.pyGrowth ?? 9.37, 2)}x) và khả năng mở rộng ngang ra nhiều node Worker.
        </p>
      </section>
    </div>
  );
}
