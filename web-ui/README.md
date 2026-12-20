# Web UI

Vue 3 + Vite + TypeScript 前端，使用 **Tailwind CSS v4** 和 **shadcn-vue（Reka UI）**，视觉风格跟随 shadcn/ui 默认的 neutral 主题。

## 开发命令

```sh
npm install
npm run dev        # http://localhost:5173，自动代理 /api 到 http://127.0.0.1:5000
npm test           # Vitest + @vue/test-utils
npm run typecheck  # vue-tsc --noEmit
npm run build      # 输出到 ../module/static/ui
```

构建产物由 Flask 后端从 `/static/ui/` 提供。

## 目录

- `src/components/ui/`：shadcn-vue CLI 生成的组件源码（Button、Card、Input、Tabs、Select、Table、Progress、Alert、Switch、Checkbox 等）。
- `src/components/`：业务组件，使用 shadcn-vue 组件和 Tailwind 工具类组织页面。
- `src/styles/shadcn.css`：唯一的全局样式入口，包含 Tailwind v4、shadcn 默认 light/dark token、字体和自定义变体。
- `components.json`：shadcn-vue CLI 配置。

## 主题与暗色模式

- 使用 shadcn/ui 默认 neutral 色板（`oklch` CSS 变量）：白色背景、近黑 primary、灰阶 border/muted，暗色使用 `.dark` 变量。
- `src/stores/ui.ts` 和 `index.html` 同时维护 `data-theme` 与 `.dark` 类，避免刷新闪烁。
- 状态色只作为 Tailwind 语义色点缀（如 `bg-emerald-500`、`bg-amber-500`、`text-destructive`）。

## 自定义约定

- `src/styles/shadcn.css` 补充了 `data-checked`、`data-unchecked`、`data-horizontal`、`data-vertical` 自定义变体，因为 Reka UI 使用 `data-state`，而 shadcn-vue vega 样式中生成了 `data-checked:` 等类名。
- 如需新增组件：`npx shadcn-vue@latest add <component>`；如重新安装已有组件，请用 `npx shadcn-vue@latest add <component> --diff` 核对本地改动。
