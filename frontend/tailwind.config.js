/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{js,ts,jsx,tsx}"],
  theme: {
    extend: {
      colors: {
        grid: {
          bg: "#090e1a",
          surface: "#111827",
          panel: "#172033",
          border: "#25314a",
        },
      },
    },
  },
  plugins: [],
};
