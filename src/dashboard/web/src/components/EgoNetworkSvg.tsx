import { useMemo, useState } from "react";
import { RotateCcw, ZoomIn, ZoomOut } from "lucide-react";
import { fmtDec, fmtGbp, fmtInt, shortTitle, titleCaseWords } from "../lib/format";
import type { EgoGraphResponse, MotifRecRow, TopEdgeRow } from "../types/api";

interface EgoNetworkSvgProps {
  data: EgoGraphResponse;
  showMotifs: boolean;
  onSelectSku: (productId: string) => void;
  fullscreen?: boolean;
  externalHoveredId?: string | null;
  onHoverSku?: (productId: string | null) => void;
}

interface NodeLayout {
  id: string;
  name: string;
  role: "A" | "B" | "B_bridge" | "C";
  x: number;
  y: number;
  lx: number;
  ly: number;
  anchor: "start" | "middle" | "end";
  radius: number;
  edge?: TopEdgeRow;
  motif?: MotifRecRow;
}

const CX = 480;
const CY = 320;
const R1 = 130;
const R_BRIDGE = 170;
const R2 = 220;
const VIEW_W = 960;
const VIEW_H = 640;

function pickTextAnchor(cos: number): "start" | "middle" | "end" {
  if (cos > 0.25) return "start";
  if (cos < -0.25) return "end";
  return "middle";
}

function splitName(text: string, max = 19): string {
  return shortTitle(text, max);
}

interface LabelBox {
  x1: number;
  y1: number;
  x2: number;
  y2: number;
}

function estimateLabelBox(node: NodeLayout): LabelBox {
  const width = node.role === "A" ? 132 : 118;
  const height = 27;
  const x1 =
    node.anchor === "start"
      ? node.lx - 2
      : node.anchor === "end"
      ? node.lx - width + 2
      : node.lx - width / 2;
  return { x1, y1: node.ly - 11, x2: x1 + width, y2: node.ly - 11 + height };
}

function boxesOverlap(a: LabelBox, b: LabelBox, pad = 4): boolean {
  return !(
    a.x2 + pad < b.x1 ||
    b.x2 + pad < a.x1 ||
    a.y2 + pad < b.y1 ||
    b.y2 + pad < a.y1
  );
}

function resolveLabelCollisions(nodes: NodeLayout[]): void {
  // Giữ cố định tâm A; đẩy nhẹ nhãn của các nút vòng B / cầu nối B / vòng C để tránh chồng chữ
  const fixed = nodes.filter((n) => n.role === "A");
  const movable = nodes.filter((n) => n.role !== "A");

  for (let pass = 0; pass < 24; pass++) {
    let moved = false;
    const all = [...fixed, ...movable];
    for (let i = 0; i < movable.length; i++) {
      const a = movable[i];
      const boxA = estimateLabelBox(a);
      for (let j = 0; j < all.length; j++) {
        const b = all[j];
        if (a.id === b.id) continue;
        const boxB = estimateLabelBox(b);
        if (boxesOverlap(boxA, boxB, 5)) {
          const cyA = (boxA.y1 + boxA.y2) / 2;
          const cyB = (boxB.y1 + boxB.y2) / 2;
          const pushY = cyA >= cyB ? 8 : -8;
          a.ly += pushY;
          // Đồng thời đẩy nhẹ ra ngoài theo chiều ngang nếu hai nhãn gần như xếp dọc hai bên trái/phải
          if (Math.abs(a.lx - b.lx) < 70) {
            a.lx += a.x >= CX ? 6 : -6;
          }
          moved = true;
        }
      }
      // Giữ nhãn nằm gọn trong vùng an toàn của khung SVG
      const clamped = estimateLabelBox(a);
      if (clamped.y1 < 26) a.ly += 26 - clamped.y1;
      if (clamped.y2 > VIEW_H - 18) a.ly -= clamped.y2 - (VIEW_H - 18);
      if (clamped.x1 < 18) {
        a.lx += 18 - clamped.x1;
        a.anchor = "start";
      }
      if (clamped.x2 > VIEW_W - 18) {
        a.lx -= clamped.x2 - (VIEW_W - 18);
        a.anchor = "end";
      }
    }
    if (!moved) break;
  }
}

export default function EgoNetworkSvg({
  data,
  showMotifs,
  onSelectSku,
  fullscreen = false,
  externalHoveredId = null,
  onHoverSku,
}: EgoNetworkSvgProps) {
  const [hoveredId, setHoveredId] = useState<string | null>(null);
  const [zoom, setZoom] = useState(1);

  const activeHoveredId = hoveredId ?? externalHoveredId ?? null;
  const setHover = (id: string | null) => {
    setHoveredId(id);
    onHoverSku?.(id);
  };

  const layout = useMemo(() => {
    const direct = data.direct_edges.slice(0, 8);
    const motifs = showMotifs ? data.motif_recommendations.slice(0, 5) : [];

    const nodes: NodeLayout[] = [
      {
        id: data.anchor.product_id,
        name: data.anchor.product_name,
        role: "A",
        x: CX,
        y: CY,
        lx: CX,
        ly: CY + 30,
        anchor: "middle",
        radius: 17,
      },
    ];

    const posMap = new Map<string, NodeLayout>();
    posMap.set(data.anchor.product_id, nodes[0]);

    // Rải đều các nút vòng trong B, né hai cực thẳng đứng (-90° / 90°) để nhãn dễ đọc
    const bCount = Math.max(direct.length, 1);
    const bStartDeg = -68;
    const bAngles: number[] = [];
    direct.forEach((edge, i) => {
      const deg = bStartDeg + (360 / bCount) * i;
      bAngles.push(deg);
      const rad = (deg * Math.PI) / 180;
      const cos = Math.cos(rad);
      const sin = Math.sin(rad);
      const x = CX + R1 * cos;
      const y = CY + R1 * sin;
      const off = 21;
      const node: NodeLayout = {
        id: edge.dst_product_id,
        name: edge.dst_name,
        role: "B",
        x,
        y,
        lx: x + cos * off,
        ly: y + sin * off - (sin > 0.35 ? -2 : 2),
        anchor: pickTextAnchor(cos),
        radius: 10.5,
        edge,
      };
      nodes.push(node);
      posMap.set(node.id, node);
    });

    // Đặt các nút cầu nối phụ vào khoảng góc trống rộng nhất giữa các nút B hiện có
    const extraBridgeMap = new Map<string, TopEdgeRow>();
    data.bridge_edges.forEach((be) => extraBridgeMap.set(be.dst_product_id, be));

    const missingBridges: Array<{ id: string; name: string }> = [];
    const seenMissing = new Set<string>();
    motifs.forEach((m) => {
      if (!posMap.has(m.bridge_product_id) && !seenMissing.has(m.bridge_product_id)) {
        seenMissing.add(m.bridge_product_id);
        missingBridges.push({ id: m.bridge_product_id, name: m.bridge_name });
      }
    });

    const gapAngles = bAngles.map((a, idx) => a + 180 / bCount + (idx % 2 === 0 ? 0 : 1));
    missingBridges.forEach((br, idx) => {
      const deg = gapAngles[(idx * 3) % Math.max(gapAngles.length, 1)] ?? 35 + idx * 135;
      const rad = (deg * Math.PI) / 180;
      const cos = Math.cos(rad);
      const sin = Math.sin(rad);
      const x = CX + R_BRIDGE * cos;
      const y = CY + R_BRIDGE * sin;
      const node: NodeLayout = {
        id: br.id,
        name: br.name,
        role: "B_bridge",
        x,
        y,
        lx: x + cos * 18,
        ly: y + sin * 18 + (sin >= 0 ? 4 : -4),
        anchor: pickTextAnchor(cos),
        radius: 9.5,
        edge: extraBridgeMap.get(br.id),
      };
      nodes.push(node);
      posMap.set(node.id, node);
    });

    // Đặt các nút vòng ngoài C gần cầu nối B tương ứng, cách nhau tối thiểu >= 44 độ
    const placedAngles: number[] = [];
    motifs.forEach((m, idx) => {
      if (posMap.has(m.recommended_product_id)) return;
      const bridgeNode = posMap.get(m.bridge_product_id);
      let baseDeg = idx * 72 - 35;
      if (bridgeNode) {
        baseDeg = (Math.atan2(bridgeNode.y - CY, bridgeNode.x - CX) * 180) / Math.PI;
      }
      let chosenDeg = baseDeg;
      for (let step = 0; step < 16; step++) {
        const candidate = baseDeg + (step % 2 === 0 ? 1 : -1) * Math.ceil(step / 2) * 20;
        const tooClose = placedAngles.some((a) => {
          const diff = Math.abs((((candidate - a) % 360) + 540) % 360 - 180);
          return diff < 42;
        });
        if (!tooClose) {
          chosenDeg = candidate;
          break;
        }
      }
      placedAngles.push(chosenDeg);
      const rad = (chosenDeg * Math.PI) / 180;
      const cos = Math.cos(rad);
      const sin = Math.sin(rad);
      const x = CX + R2 * cos;
      const y = CY + R2 * sin;
      const labelOffset = 22;
      const node: NodeLayout = {
        id: m.recommended_product_id,
        name: m.recommended_name,
        role: "C",
        x,
        y,
        lx: x + cos * labelOffset,
        ly: y + sin * labelOffset - 2,
        anchor: pickTextAnchor(cos),
        radius: 11,
        motif: m,
      };
      nodes.push(node);
      posMap.set(node.id, node);
    });

    resolveLabelCollisions(nodes);

    const abEdges = nodes
      .filter((n) => n.role === "B" || n.role === "B_bridge")
      .map((n) => ({ target: n, isBridgeOnly: n.role === "B_bridge" }));

    const bcEdges = motifs
      .map((m) => ({
        motif: m,
        from: posMap.get(m.bridge_product_id),
        to: posMap.get(m.recommended_product_id),
      }))
      .filter((e): e is { motif: MotifRecRow; from: NodeLayout; to: NodeLayout } =>
        Boolean(e.from && e.to && e.from.id !== e.to.id)
      );

    return { nodes, posMap, abEdges, bcEdges };
  }, [data, showMotifs]);

  // Tính tập nút và cạnh được làm nổi bật khi di chuột dò đường đi A -> B -> C
  const highlighted = useMemo(() => {
    if (!activeHoveredId) return null;
    const set = new Set<string>([data.anchor.product_id, activeHoveredId]);
    layout.bcEdges.forEach((e) => {
      if (e.to.id === activeHoveredId) set.add(e.from.id);
      if (e.from.id === activeHoveredId) set.add(e.to.id);
    });
    return set;
  }, [activeHoveredId, data.anchor.product_id, layout.bcEdges]);

  const hoveredNode = activeHoveredId ? layout.posMap.get(activeHoveredId) ?? null : null;

  const nodeColor = (role: NodeLayout["role"]) => {
    if (role === "A") return "#9B2226";
    if (role === "B") return "#335C67";
    if (role === "B_bridge") return "#57534E";
    return "#2D6A4F";
  };

  return (
    <div className="flex flex-col">
      {/* Vùng vẽ đồ thị SVG */}
      <div
        className={`relative overflow-hidden rounded-sm border border-hairline bg-surface/35 ${
          fullscreen ? "h-[70vh] min-h-[500px]" : "h-[500px] lg:h-[520px]"
        }`}
      >
        {/* Nút thu phóng tối giản ở góc trên phải */}
        <div className="absolute right-3 top-3 z-10 flex items-center gap-1 rounded-sm border border-hairline bg-canvas/95 p-0.5">
          <button
            type="button"
            onClick={() => setZoom((z) => Math.max(0.8, Number((z - 0.15).toFixed(2))))}
            className="rounded-[3px] p-1 text-muted hover:bg-surface hover:text-ink"
            aria-label="Thu nhỏ đồ thị"
          >
            <ZoomOut className="h-3.5 w-3.5" />
          </button>
          <span className="min-w-[38px] text-center text-[11px] text-muted tabular-nums">
            {Math.round(zoom * 100)}%
          </span>
          <button
            type="button"
            onClick={() => setZoom((z) => Math.min(1.8, Number((z + 0.15).toFixed(2))))}
            className="rounded-[3px] p-1 text-muted hover:bg-surface hover:text-ink"
            aria-label="Tăng tỷ lệ hiển thị"
          >
            <ZoomIn className="h-3.5 w-3.5" />
          </button>
          {zoom !== 1 && (
            <button
              type="button"
              onClick={() => setZoom(1)}
              className="rounded-[3px] p-1 text-muted hover:bg-surface hover:text-ink"
              aria-label="Đặt lại tỷ lệ"
            >
              <RotateCcw className="h-3.5 w-3.5" />
            </button>
          )}
        </div>

        <svg
          viewBox={`0 0 ${VIEW_W} ${VIEW_H}`}
          className="h-full w-full select-none"
          role="img"
          aria-label={`Ego-Network sản phẩm ${data.anchor.product_id} ${data.anchor.product_name}`}
        >
          <defs>
            <marker
              id="arrow-motif"
              viewBox="0 0 10 10"
              refX="8.5"
              refY="5"
              markerWidth="6"
              markerHeight="6"
              orient="auto-start-reverse"
            >
              <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#2D6A4F" />
            </marker>
            <marker
              id="arrow-motif-hi"
              viewBox="0 0 10 10"
              refX="8.5"
              refY="5"
              markerWidth="6.5"
              markerHeight="6.5"
              orient="auto-start-reverse"
            >
              <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#9B2226" />
            </marker>
          </defs>

          <g transform={`translate(${CX}, ${CY}) scale(${zoom}) translate(${-CX}, ${-CY})`}>
            {/* Hai vòng tròn đồng tâm định hướng (Vòng B và Vòng C) */}
            <circle
              cx={CX}
              cy={CY}
              r={R1}
              fill="none"
              stroke="#D6CFC2"
              strokeWidth="1"
              strokeDasharray="2 5"
            />
            {showMotifs && (
              <circle
                cx={CX}
                cy={CY}
                r={R2}
                fill="none"
                stroke="#D6CFC2"
                strokeWidth="1"
                strokeDasharray="2 5"
              />
            )}

            {/* Chú thích góc nhỏ chỉ tên vòng (không đè lên các nút phía trên) */}
            <g transform="translate(18, 22)">
              <text x="0" y="0" fontSize="9.5" fill="#57534E">
                Vòng trong (B) · Đồng mua trực tiếp (số trên nét liền = số đơn chung)
              </text>
              {showMotifs && (
                <text x="0" y="15" fontSize="9.5" fill="#2D6A4F">
                  Vòng ngoài (C) · Gợi ý bắc cầu 2 bước (nét đứt)
                </text>
              )}
            </g>

            {/* Các cạnh trực tiếp A -> B */}
            {layout.abEdges.map(({ target, isBridgeOnly }) => {
              const active = !highlighted || highlighted.has(target.id);
              const mx = CX + (target.x - CX) * 0.64;
              const my = CY + (target.y - CY) * 0.64;
              const count = target.edge?.co_purchase_count;
              return (
                <g key={`ab-${target.id}`} opacity={active ? 1 : 0.16} className="transition-opacity">
                  <line
                    x1={CX}
                    y1={CY}
                    x2={target.x}
                    y2={target.y}
                    stroke={isBridgeOnly ? "#78716C" : "#335C67"}
                    strokeWidth={activeHoveredId === target.id ? 2.4 : isBridgeOnly ? 1.2 : 1.5}
                    strokeDasharray={isBridgeOnly ? "4 3" : undefined}
                  />
                  {count != null && (
                    <text
                      x={mx}
                      y={my}
                      textAnchor="middle"
                      dominantBaseline="central"
                      fontSize="9.5"
                      fontWeight="500"
                      fill="#335C67"
                      className="tabular-nums"
                      style={{ paintOrder: "stroke", stroke: "#F6F3ED", strokeWidth: 4.5 }}
                    >
                      {count}
                    </text>
                  )}
                </g>
              );
            })}

            {/* Các cạnh gợi ý 2 bước (Motif) B -> C uốn cong Bézier hướng ra ngoài để tránh cắt xuyên nút B lân cận */}
            {layout.bcEdges.map(({ motif, from, to }) => {
              const active =
                !highlighted || (highlighted.has(from.id) && highlighted.has(to.id));
              const focused = activeHoveredId === to.id || activeHoveredId === from.id;
              const dx = to.x - from.x;
              const dy = to.y - from.y;
              const dist = Math.hypot(dx, dy) || 1;
              const x1 = from.x + (dx / dist) * (from.radius + 2);
              const y1 = from.y + (dy / dist) * (from.radius + 2);
              const x2 = to.x - (dx / dist) * (to.radius + 5);
              const y2 = to.y - (dy / dist) * (to.radius + 5);

              // Điểm điều khiển uốn ra phía ngoài so với tâm (CX, CY)
              const mx0 = (x1 + x2) / 2;
              const my0 = (y1 + y2) / 2;
              let nx = -dy / dist;
              let ny = dx / dist;
              if (nx * (mx0 - CX) + ny * (my0 - CY) < 0) {
                nx = -nx;
                ny = -ny;
              }
              const curveOffset = Math.min(28, dist * 0.18);
              const cpx = mx0 + nx * curveOffset;
              const cpy = my0 + ny * curveOffset;
              // Đỉnh của đường cong Bézier bậc 2 tại t = 0.5
              const mx = 0.25 * x1 + 0.5 * cpx + 0.25 * x2;
              const my = 0.25 * y1 + 0.5 * cpy + 0.25 * y2;
              const showLiftLabel = focused;
              return (
                <g key={`bc-${from.id}-${to.id}`} opacity={active ? 1 : 0.14} className="transition-opacity">
                  <path
                    d={`M ${x1} ${y1} Q ${cpx} ${cpy} ${x2} ${y2}`}
                    fill="none"
                    stroke={focused ? "#9B2226" : "#2D6A4F"}
                    strokeWidth={focused ? 2.1 : 1.35}
                    strokeDasharray="5 3.5"
                    markerEnd={focused ? "url(#arrow-motif-hi)" : "url(#arrow-motif)"}
                  />
                  {showLiftLabel && (
                    <text
                      x={mx}
                      y={my}
                      textAnchor="middle"
                      dominantBaseline="central"
                      fontSize="9.5"
                      fontWeight="600"
                      fill="#9B2226"
                      className="tabular-nums"
                      style={{ paintOrder: "stroke", stroke: "#FAF9F6", strokeWidth: 5 }}
                    >
                      lift {motif.bc_lift.toFixed(1)}
                    </text>
                  )}
                </g>
              );
            })}

            {/* Các nút sản phẩm (click nút B/C để xoay tâm đồ thị) */}
            {layout.nodes.map((node) => {
              const isCenter = node.role === "A";
              const active = !highlighted || highlighted.has(node.id);
              const isHover = activeHoveredId === node.id;
              const fill = nodeColor(node.role);

              return (
                <g
                  key={node.id}
                  opacity={active ? 1 : 0.2}
                  className={isCenter ? "cursor-default" : "cursor-pointer"}
                  onMouseEnter={() => setHover(node.id)}
                  onMouseLeave={() => setHover(null)}
                  onClick={() => {
                    if (!isCenter) onSelectSku(node.id);
                  }}
                >
                  <title>{`${node.id} — ${titleCaseWords(node.name)}`}</title>
                  {isHover && (
                    <circle
                      cx={node.x}
                      cy={node.y}
                      r={node.radius + 5}
                      fill="none"
                      stroke={fill}
                      strokeWidth="1.2"
                      strokeOpacity="0.55"
                    />
                  )}
                  <circle
                    cx={node.x}
                    cy={node.y}
                    r={node.radius}
                    fill={fill}
                    stroke="#FAF9F6"
                    strokeWidth={isCenter ? 2.8 : 2}
                  />
                  {isCenter && (
                    <text
                      x={node.x}
                      y={node.y}
                      textAnchor="middle"
                      dominantBaseline="central"
                      fontSize="9.5"
                      fontWeight="700"
                      fill="#FAF9F6"
                    >
                      A
                    </text>
                  )}

                  {/* Nhãn nhiều dòng có viền nền sáng để đọc rõ trên mọi nền cạnh */}
                  <text
                    x={node.lx}
                    y={node.ly}
                    textAnchor={node.anchor}
                    fontSize={isCenter ? "11.5" : "10.5"}
                    fontWeight={isCenter || node.role === "C" ? "600" : "500"}
                    fill={isCenter ? "#9B2226" : node.role === "C" ? "#1E4635" : "#1C1917"}
                    className="tabular-nums"
                    style={{
                      paintOrder: "stroke",
                      stroke: "#F8F6F1",
                      strokeWidth: 4.5,
                      strokeLinejoin: "round",
                    }}
                  >
                    {node.id}
                  </text>
                  <text
                    x={node.lx}
                    y={node.ly + 12.5}
                    textAnchor={node.anchor}
                    fontSize={isCenter ? "9.5" : "9.0"}
                    fill="#57534E"
                    style={{
                      paintOrder: "stroke",
                      stroke: "#F8F6F1",
                      strokeWidth: 4,
                      strokeLinejoin: "round",
                    }}
                  >
                    {splitName(node.name, isCenter ? 18 : 19)}
                  </text>
                </g>
              );
            })}
          </g>
        </svg>
      </div>

      {/* Thanh chú thích phía dưới và thông tin chi tiết khi di chuột */}
      <div className="mt-2.5 flex flex-col justify-between gap-2 border-t border-hairline pt-2.5 text-[12px] text-muted sm:flex-row sm:items-center">
        <div className="flex flex-wrap items-center gap-x-4 gap-y-1">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-full bg-crimson" />
            <span>Tâm A ({data.anchor.product_id})</span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-full bg-teal" />
            <span>Đồng mua trực tiếp B</span>
          </span>
          {showMotifs && (
            <span className="inline-flex items-center gap-1.5">
              <span className="h-2.5 w-2.5 rounded-full bg-moss" />
              <span>Gợi ý 2 bước C</span>
            </span>
          )}
        </div>

        <div className="min-h-[18px] text-right tabular-nums">
          {hoveredNode ? (
            hoveredNode.role === "A" ? (
              <span className="text-ink">
                <strong className="font-mono text-crimson">{hoveredNode.id}</strong>{" "}
                ({titleCaseWords(hoveredNode.name)}) — W-PR{" "}
                {data.anchor.weighted_pagerank.toFixed(5)} (hạng #{data.anchor.weighted_rank}) ·{" "}
                {fmtInt(data.anchor.total_orders)} đơn · {fmtGbp(data.anchor.total_revenue)}
              </span>
            ) : hoveredNode.motif ? (
              <span className="text-ink">
                <strong className="font-mono text-moss">{hoveredNode.id}</strong>{" "}
                ({titleCaseWords(hoveredNode.name)}) qua cầu{" "}
                <span className="font-mono">{hoveredNode.motif.bridge_product_id}</span> · Score{" "}
                <strong>{hoveredNode.motif.cross_sell_score.toFixed(3)}</strong> · lift{" "}
                {fmtDec(hoveredNode.motif.bc_lift, 2)} — nhấn để xoay tâm
              </span>
            ) : hoveredNode.edge ? (
              <span className="text-ink">
                <strong className="font-mono text-teal">{hoveredNode.id}</strong>{" "}
                ({titleCaseWords(hoveredNode.name)}) ·{" "}
                {hoveredNode.edge.co_purchase_count} đơn chung · lift{" "}
                {fmtDec(hoveredNode.edge.lift, 2)} · conf{" "}
                {fmtDec(hoveredNode.edge.confidence * 100, 1)}% — nhấn để xoay tâm
              </span>
            ) : (
              <span className="text-ink">
                <strong className="font-mono">{hoveredNode.id}</strong>{" "}
                ({titleCaseWords(hoveredNode.name)}) — nhấn để xoay tâm
              </span>
            )
          ) : (
            <span>Di chuột để soi tên đầy đủ &amp; trọng số · Nhấn nút B hoặc C để xoay tâm sản phẩm</span>
          )}
        </div>
      </div>
    </div>
  );
}
