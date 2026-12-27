import { Search } from "lucide-react";

export type TabId = "overview" | "batch" | "graph" | "benchmarks";

interface MastheadProps {
  activeTab: TabId;
  onSelectTab: (tab: TabId) => void;
  onOpenSearch: () => void;
}

const TABS: Array<{ id: TabId; label: string }> = [
  { id: "overview", label: "Tổng quan & Lakehouse" },
  { id: "batch", label: "Doanh thu & RFM" },
  { id: "graph", label: "Đồ thị & PageRank" },
  { id: "benchmarks", label: "Thực nghiệm" },
];

export default function Masthead({ activeTab, onSelectTab, onOpenSearch }: MastheadProps) {
  const isMac =
    typeof navigator !== "undefined" && /Mac|iPhone|iPad/i.test(navigator.platform);
  const shortcutLabel = isMac ? "⌘K" : "Ctrl+K";

  return (
    <header className="sticky top-0 z-30 border-b border-hairline bg-canvas/95 backdrop-blur-sm">
      <div className="mx-auto flex h-14 max-w-[1380px] items-center justify-between gap-4 px-5 sm:px-8">
        {/* Bên trái: Tiêu đề học thuật gọn nhẹ */}
        <button
          type="button"
          onClick={() => onSelectTab("overview")}
          className="group flex shrink-0 items-baseline gap-2.5 text-left focus:outline-none"
        >
          <span className="font-serif text-[17px] font-semibold tracking-tight text-ink group-hover:text-crimson transition-colors">
            IT3150 · Project I
          </span>
          <span className="hidden text-[12px] text-muted tabular-nums xl:inline">
            Đặng Minh Quân · 202416323
          </span>
        </button>

        {/* Ở giữa: 4 tab điều hướng ngang kèm gạch chân mảnh cho tab đang chọn */}
        <nav
          aria-label="Điều hướng chính"
          className="flex h-full min-w-0 items-stretch gap-4 overflow-x-auto sm:gap-5 xl:gap-7"
        >
          {TABS.map((tab) => {
            const active = tab.id === activeTab;
            return (
              <button
                key={tab.id}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => onSelectTab(tab.id)}
                className={`relative flex shrink-0 items-center whitespace-nowrap px-0.5 text-[13.5px] transition-colors focus:outline-none ${
                  active
                    ? "font-medium text-ink"
                    : "font-normal text-muted hover:text-ink"
                }`}
              >
                {tab.label}
                {active && (
                  <span
                    aria-hidden="true"
                    className="absolute inset-x-0 bottom-0 h-[2px] bg-crimson"
                  />
                )}
              </button>
            );
          })}
        </nav>

        {/* Bên phải: Nút mở hộp thoại tìm nhanh mã SKU */}
        <button
          type="button"
          onClick={onOpenSearch}
          className="flex shrink-0 items-center gap-2 rounded-sm border border-hairline bg-surface/60 px-2.5 py-1.5 text-[12.5px] text-muted transition-colors hover:border-ink/40 hover:text-ink focus:outline-none"
          aria-label="Tìm nhanh mã SKU (Ctrl+K)"
        >
          <Search className="h-3.5 w-3.5 shrink-0 stroke-[1.75]" />
          <span className="hidden xl:inline">Tìm SKU...</span>
          <kbd className="rounded-[3px] border border-hairline bg-canvas px-1.5 py-0.5 font-sans text-[10.5px] font-medium text-muted tabular-nums">
            {shortcutLabel}
          </kbd>
        </button>
      </div>
    </header>
  );
}
