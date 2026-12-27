# Bộ Slide LaTeX Beamer — Chuẩn nhận diện HUST 2026

Thư mục này chứa mã nguồn Beamer sử dụng trực tiếp theme [`dangminhquandk/HUST-Beamer-Theme`](https://github.com/dangminhquandk/HUST-Beamer-Theme) (`color=red`, `bar=thin`, `footerlogo=mark`, `sectionpage=panel`, `progressbar=on`, `footermeta=on`, `headerright=pagenumber`, `numbering=fraction`, `framebg=on`).

## Cách biên dịch ra PDF

### Cách 1: Overleaf (Khuyên dùng, không cần cài TeX trên máy)
1. Nén thư mục `docs/slides_hust_beamer/` cùng thư mục `docs/figures/` (giữ cấu trúc `slides_hust_beamer/` và `figures/` ngang cấp).
2. Tải lên Overleaf → chọn **Menu → Compiler → LuaLaTeX** và đặt Main document là `slides_hust_beamer/main.tex`.
3. Nhấn **Recompile**.

### Cách 2: Local (macOS BasicTeX / TeX Live)
Nếu sử dụng bản BasicTeX tối giản (thiếu `beamer` và các gói mở rộng của theme), cài đặt một lần bằng quyền quản trị:

```bash
sudo tlmgr update --self
sudo tlmgr install beamer tcolorbox xstring multirow enumitem tasks \
  derivative nicematrix nicefrac siunitx cleveref algorithm2e minted \
  biblatex biber adjustbox wrapfig pgfopts
```

Sau đó biên dịch:

```bash
cd docs/slides_hust_beamer
lualatex -shell-escape main.tex && biber main && lualatex -shell-escape main.tex && lualatex -shell-escape main.tex
```

> Lưu ý: Bản slide PowerPoint chỉnh sửa được trực tiếp theo đúng quy chuẩn màu sắc, ảnh nền 16:9, tỷ lệ lề và font chữ của `HUST-Beamer-Theme` nằm tại `docs/SLIDE_DECK_PROJECT_1.pptx`.
