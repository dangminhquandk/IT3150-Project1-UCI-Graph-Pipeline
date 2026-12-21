/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        canvas: "#FAF9F6",
        surface: "#F2EFE9",
        ink: "#1C1917",
        muted: "#57534E",
        hairline: "#D6CFC2",
        crimson: "#9B2226",
        moss: "#2D6A4F",
        teal: "#335C67",
        ochre: "#B07D3B",
        stone: "#A8A29E",
      },
      fontFamily: {
        serif: ['"Source Serif 4"', "Georgia", "serif"],
        sans: ['"Be Vietnam Pro"', "system-ui", "-apple-system", "sans-serif"],
      },
      borderRadius: {
        sm: "4px",
        md: "6px",
      },
    },
  },
  plugins: [],
};
