import { foldkit } from "@foldkit/vite-plugin";
import tailwindcss from "@tailwindcss/vite";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [tailwindcss(), foldkit()],
  optimizeDeps: {
    entries: ["src/entry.ts"],
    // The foldkit plugin excludes foldkit from pre-bundling, so its bare imports of the
    // Effect barrels are never discovered: pre-bundle them (one copy of Effect).
    include: ["effect", "effect/Function", "effect/http", "@effect/platform-browser"],
  },
});
