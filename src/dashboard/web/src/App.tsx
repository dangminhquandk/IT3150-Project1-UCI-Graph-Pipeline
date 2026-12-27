import { useCallback, useEffect, useState } from "react";
import Masthead, { type TabId } from "./components/Masthead";
import SkuSearchModal from "./components/SkuSearchModal";
import OverviewTab from "./views/OverviewTab";
import BatchTab from "./views/BatchTab";
import GraphTab from "./views/GraphTab";
import BenchmarksTab from "./views/BenchmarksTab";

export default function App() {
  const [activeTab, setActiveTab] = useState<TabId>("overview");
  const [searchOpen, setSearchOpen] = useState(false);
  const [focusedSku, setFocusedSku] = useState<string>("22423");

  // Phím tắt toàn cục Ctrl+K / Cmd+K để mở hộp thoại tìm nhanh mã SKU
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setSearchOpen((prev) => !prev);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const handleJumpToSku = useCallback((productId: string) => {
    setFocusedSku(productId);
    setActiveTab("graph");
  }, []);

  return (
    <div className="min-h-screen bg-canvas text-ink">
      <Masthead
        activeTab={activeTab}
        onSelectTab={setActiveTab}
        onOpenSearch={() => setSearchOpen(true)}
      />

      <main className="mx-auto max-w-[1380px] px-5 pb-16 pt-8 sm:px-8">
        {activeTab === "overview" && <OverviewTab />}
        {activeTab === "batch" && <BatchTab />}
        {activeTab === "graph" && (
          <GraphTab
            anchorSku={focusedSku}
            onChangeAnchorSku={setFocusedSku}
            onOpenSearch={() => setSearchOpen(true)}
          />
        )}
        {activeTab === "benchmarks" && <BenchmarksTab />}
      </main>

      <footer className="border-t border-hairline bg-canvas">
        <div className="mx-auto flex max-w-[1380px] flex-col items-start justify-between gap-2 px-5 py-5 text-[12px] text-muted sm:flex-row sm:items-center sm:px-8">
          <span>
            Trường CNTT&amp;TT (SoICT) — ĐHBK Hà Nội · GVHD: TS. Đỗ Tuấn Anh
          </span>
          <span className="tabular-nums">
            Dữ liệu: UCI Online Retail II (1,067,371 giao dịch) · Phục vụ chỉ-đọc qua SQLite 3 &amp; FastAPI
          </span>
        </div>
      </footer>

      <SkuSearchModal
        open={searchOpen}
        onClose={() => setSearchOpen(false)}
        onSelectSku={handleJumpToSku}
      />
    </div>
  );
}
