# 013 · 面板图标

## 为什么

浏览器标签页上是默认的空白页/文件图标，打开多个域名后认不出 shuttle。面板本身是深色科技风，需要一个在 16px 下也认得出的标记。

## 做什么

- 新增 `internal/dashboard/web/favicon.svg`：深色圆角底 + 蓝色梭形（shuttle）+ 穿过它的引线，与面板配色一致（`#171a21` / `#5b9dff` / `#e6e9ef`）。
- `index.html`、`settings.html` 的 `<head>` 加 `<link rel="icon" type="image/svg+xml" href="/favicon.svg">`。
- 由现有 `embed web` + `http.FileServer` 直接服务，不加路由、不加构建步骤。

## 不做

- 不做多尺寸 ICO / apple-touch-icon。当前只服务桌面浏览器标签页。
- 不在 `shuttle` 正文里加品牌说明，图标只解决识别问题。
