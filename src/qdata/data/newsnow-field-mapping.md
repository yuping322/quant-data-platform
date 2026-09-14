# NewsNow 数据源字段映射大全

> **定位**：NewsNow 新闻数据源的原始字段 → 项目标准字段的统一映射表。
> 通过 HTTP API (`https://newsnow.busiyi.world`) 获取聚合新闻数据。

---

# 新闻源

## `GET /api/s` — 获取可用新闻源

**对应方法**：`get_news_sources()`

| NewsNow JSON 字段 | 标准字段 | 说明 |
|-------------------|----------|------|
| `source_id` | `source_id` | 来源 ID |
| `name` | `name` | 来源名称 |
| `column` | `column` | 分类 |
| `type` | `type` | 类型 |
| `interval` | `interval` | 更新频率 |
| `home` | `home` | 首页链接 |
| `title` | `title` | 标题 |
| `desc` | `desc` | 描述 |

**来源示例**：`zhihu` (知乎)、`weibo` (微博)、`wallstreetcn-quick` (华尔街见闻快讯)、`cls` (财联社)

---

# 新闻数据

## `GET /api/s?id={sid}` — 获取指定源新闻

**对应方法**：`get_news_data(source_id, limit)`

| NewsNow JSON 字段 | 标准字段 | 说明 |
|-------------------|----------|------|
| `id` | `id` | 新闻 ID |
| `title` | `title` | 新闻标题 |
| `url` | `url` | 链接 |
| `mobileUrl` | `mobile_url` | 移动端链接 |
| `pub_date` | `pub_date` | 发布时间 |
| `extra` | `extra` | 扩展 JSON 数据 |

---

# 通用

NewsNow 适配器不继承 `AbstractDataSource`（而是继承 `NewsMixin`），
因此不涉及 `get_stock_daily`/`get_valuation` 等数据接口的字段映射。
